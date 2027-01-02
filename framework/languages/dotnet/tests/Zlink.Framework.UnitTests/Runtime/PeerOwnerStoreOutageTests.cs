using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class PeerOwnerStoreOutageTests
{
    private static readonly TimeSpan PollingInterval = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan LeaseTtl = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task AgedSpotRouteStaysUsableOnStoreCommunicationFailureAndThrottlesRetries()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var owner = await ClaimOwnerAsync(backing, "owner-a");
        var confirmedStoreTime = time.GetUtcNow();
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5),
            OwnerLeaseTtl = LeaseTtl,
        };
        var readCount = 0;
        var failReads = false;
        var store = OutageProxy.Create(
            backing,
            onReadAuthority: () =>
            {
                Interlocked.Increment(ref readCount);
                if (failReads)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "store offline",
                        innerException: new IOException("connection closed")
                    );
            }
        );
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(store, leases, options: options);

        const string spotId = "outage-route-spot";
        var nodeKey = new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("node-a"));
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await backing.UpdateMeshNodeAsync(
                    new ZLinkMeshNodeDescriptor(
                        nodeKey.MeshName,
                        nodeKey.Rid,
                        1,
                        1,
                        "tcp://127.0.0.1:7300",
                        new Dictionary<string, int>(),
                        "plain",
                        owner.OwnerId,
                        owner.LeaseGeneration,
                        time.GetUtcNow()
                    )
                    {
                        ObjectRole = ZLinkMeshNodeObjectRole.Server,
                        EntrySpotId = "entry-a",
                        State = ZLinkFrameworkRuntimeState.Serving,
                        ObjectCapabilities =
                        [
                            new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.UserSpot,
                                "room",
                                ZLinkObjectMaintenancePolicyKind.Recreate,
                                false,
                                0,
                                false
                            ),
                        ],
                        Capacity = new ZLinkPlacementCapacity(
                            new ZLinkPopulationCapacity(0, 0, 0),
                            new ZLinkPopulationCapacity(0, 0, 0),
                            [
                                new ZLinkSpotTypeCapacity(
                                    ZLinkPlacementObjectKind.UserSpot,
                                    "room",
                                    0,
                                    0,
                                    0
                                ),
                            ]
                        ),
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var payload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
            new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Ready,
                "room",
                spotId,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                "mesh",
                RoutingId.From("node-a"),
                1
            )
        );
        var reserve = await backing.ReserveAsync(
            new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.UserSpot,
                key,
                "room",
                ReadOnlyMemory<byte>.Empty,
                new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("node-a")),
                1,
                owner,
                payload,
                new ZLinkCapacityVector(
                    0,
                    1,
                    new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, "room", 1)
                )
            )
        );
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(reserve).Reservation;
        var committed = await backing.CommitAsync(reservation, payload);
        Assert.IsType<ZLinkObjectCommitResult.Committed>(committed);

        var spotKey = new ZLinkSpotLocationKey(spotId);
        var first = await resolvers.ResolveSpotRowWithStatusAsync(spotKey);
        Assert.NotNull(first.Row);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, first.Kind);
        Assert.Equal(1, Volatile.Read(ref readCount));

        // Age past RouteCacheMaxAge while the Store starts failing with a communication error.
        failReads = true;
        time.Advance(options.RouteCacheMaxAge + TimeSpan.FromSeconds(1));
        var fallback = await resolvers.ResolveSpotRowWithStatusAsync(spotKey);
        Assert.NotNull(fallback.Row);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, fallback.Kind);
        Assert.Equal(2, Volatile.Read(ref readCount));

        // Within OwnerLeaseRenewInterval, aged entry is reused without another Store read.
        var throttled = await resolvers.ResolveSpotRowWithStatusAsync(spotKey);
        Assert.NotNull(throttled.Row);
        Assert.Equal(2, Volatile.Read(ref readCount));

        // After OwnerLeaseRenewInterval elapses, one retry is attempted and still falls back.
        time.Advance(options.OwnerLeaseRenewInterval);
        var retried = await resolvers.ResolveSpotRowWithStatusAsync(spotKey);
        Assert.NotNull(retried.Row);
        Assert.Equal(3, Volatile.Read(ref readCount));

        // Confirmed Store time reaching lease expiry removes the remembered entry immediately.
        confirmedStoreTime = time.GetUtcNow() + LeaseTtl * 2;
        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await resolvers.ResolveSpotRowWithStatusAsync(spotKey)
        );
    }

    [Fact]
    public async Task AgedActorRouteStaysUsableOnStoreCommunicationFailureAndThrottlesRetries()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var owner = await ClaimOwnerAsync(backing, "owner-actor");
        var confirmedStoreTime = time.GetUtcNow();
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5),
            OwnerLeaseTtl = LeaseTtl,
        };
        var readCount = 0;
        var failReads = false;
        var store = OutageProxy.Create(
            backing,
            onReadAuthority: () =>
            {
                Interlocked.Increment(ref readCount);
                if (failReads)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "store offline",
                        innerException: new IOException("connection closed")
                    );
            }
        );
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(store, leases, options: options);

        const string actorId = "outage-route-actor";
        var nodeKey = new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("node-a"));
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await backing.UpdateMeshNodeAsync(
                    new ZLinkMeshNodeDescriptor(
                        nodeKey.MeshName,
                        nodeKey.Rid,
                        1,
                        1,
                        "tcp://127.0.0.1:7301",
                        new Dictionary<string, int>(),
                        "plain",
                        owner.OwnerId,
                        owner.LeaseGeneration,
                        time.GetUtcNow()
                    )
                    {
                        ObjectRole = ZLinkMeshNodeObjectRole.Server,
                        EntrySpotId = "entry-a",
                        State = ZLinkFrameworkRuntimeState.Serving,
                        ObjectCapabilities =
                        [
                            new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.Actor,
                                "player",
                                ZLinkObjectMaintenancePolicyKind.Recreate,
                                false,
                                0,
                                true
                            ),
                        ],
                        Capacity = new ZLinkPlacementCapacity(
                            new ZLinkPopulationCapacity(0, 0, 0),
                            new ZLinkPopulationCapacity(0, 0, 0),
                            []
                        ),
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var payload = ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                "player",
                actorId,
                "entry-a",
                1,
                ZLinkSpotKind.Entry,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                "mesh",
                RoutingId.From("node-a"),
                1
            )
        );
        var reserve = await backing.ReserveAsync(
            new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.Actor,
                key,
                "player",
                ReadOnlyMemory<byte>.Empty,
                new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("node-a")),
                1,
                owner,
                payload,
                new ZLinkCapacityVector(1, 0, null)
            )
        );
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(reserve).Reservation;
        var committed = await backing.CommitAsync(reservation, payload);
        Assert.IsType<ZLinkObjectCommitResult.Committed>(committed);

        var actorKey = new ZLinkActorLocationKey(actorId);
        var first = await resolvers.ResolveActorRowWithStatusAsync(actorKey);
        Assert.NotNull(first.Row);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, first.Kind);
        Assert.Equal(1, Volatile.Read(ref readCount));

        failReads = true;
        time.Advance(options.RouteCacheMaxAge + TimeSpan.FromSeconds(1));
        var fallback = await resolvers.ResolveActorRowWithStatusAsync(actorKey);
        Assert.NotNull(fallback.Row);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, fallback.Kind);
        Assert.Equal(2, Volatile.Read(ref readCount));

        var throttled = await resolvers.ResolveActorRowWithStatusAsync(actorKey);
        Assert.NotNull(throttled.Row);
        Assert.Equal(2, Volatile.Read(ref readCount));

        time.Advance(options.OwnerLeaseRenewInterval);
        var retried = await resolvers.ResolveActorRowWithStatusAsync(actorKey);
        Assert.NotNull(retried.Row);
        Assert.Equal(3, Volatile.Read(ref readCount));

        confirmedStoreTime = time.GetUtcNow() + LeaseTtl * 2;
        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await resolvers.ResolveActorRowWithStatusAsync(actorKey)
        );
    }

    [Fact]
    public async Task RememberedPeerOwnerDoesNotWaitForInFlightRefresh()
    {
        var time = new ManualTimeProvider();
        var confirmedStoreTime = time.GetUtcNow();
        var rid = RoutingId.From("peer-a");
        const string meshName = "mesh";
        const string ownerId = "owner-peer";
        const long leaseGen = 3;
        var descriptor = new ZLinkMeshNodeDescriptor(
            meshName,
            rid,
            9,
            1,
            "tcp://127.0.0.1:7100",
            new Dictionary<string, int>(),
            "plain",
            ownerId,
            leaseGen,
            time.GetUtcNow()
        );
        var leaseGate = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var blockLease = false;
        var store = SourceRequestOwnerContractTests.SourceOwnerStore.Create(
            [descriptor],
            new ZLinkLocationOwnerToken(ownerId, leaseGen),
            time
        );
        var proxy = BlockingLeaseStore.Create(
            store,
            ownerId,
            () => blockLease ? leaseGate.Task : null
        );
        var options = new ZLinkLocationOptions { PollingInterval = PollingInterval };
        var leases = new ZLinkOwnerLeaseTracker(proxy, options, time);
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var peers = new ZLinkStoreLocationResolvers(proxy, leases, options: options);
        var pump = new ZLinkMeshDispatchPump(null!, new ZLinkMeshCompletionTable());
        pump.SetRequestSourceAcceptance(
            new ZLinkRequestSourceFenceResolver(peers, leases, meshName)
        );
        var expected = new ZLinkServiceWireCodec.RequestSourceFence(
            ownerId,
            (ulong)leaseGen,
            rid,
            9
        );

        Assert.Single(await peers.ListLiveMeshNodesAsync(meshName));
        pump.ObserveRequestSourceFence(expected);

        // Start a blocked lease refresh in the background after PollingInterval.
        blockLease = true;
        time.Advance(PollingInterval + TimeSpan.FromSeconds(1));
        var refreshTask = leases.IsOwnerTokenLiveAsync(
            new ZLinkLocationOwnerToken(ownerId, leaseGen)
        );
        Assert.False(refreshTask.IsCompleted);

        // A message from the peer with a valid remembered value must not wait for the refresh.
        var acceptTask = pump.AcceptRequestSourceAsync(rid, 9, CancellationToken.None).AsTask();
        Assert.Equal(expected, await acceptTask.WaitAsync(TimeSpan.FromSeconds(2)));

        leaseGate.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(ownerId, leaseGen),
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        Assert.True(await refreshTask.AsTask().WaitAsync(TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task LeaseTokenMismatchDropsRememberedValueAndRereadsDescriptorOnce()
    {
        var time = new ManualTimeProvider();
        var confirmedStoreTime = time.GetUtcNow();
        var rid = RoutingId.From("peer-b");
        const string meshName = "mesh";
        const string ownerId = "owner-b";
        var v1 = new ZLinkMeshNodeDescriptor(
            meshName,
            rid,
            11,
            1,
            "tcp://127.0.0.1:7200",
            new Dictionary<string, int>(),
            "plain",
            ownerId,
            1,
            time.GetUtcNow()
        );
        var v2 = v1 with { LeaseGeneration = 2, DescriptorRevision = 2 };
        var descriptors = new[] { v1 };
        var currentLease = new ZLinkLocationOwnerToken(ownerId, 1);
        var descriptorReads = 0;
        var store = MutableOwnerStore.Create(
            () =>
            {
                Interlocked.Increment(ref descriptorReads);
                return descriptors;
            },
            () => currentLease,
            time
        );
        var options = new ZLinkLocationOptions { PollingInterval = PollingInterval };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var peers = new ZLinkStoreLocationResolvers(store, leases, options: options);
        var pump = new ZLinkMeshDispatchPump(null!, new ZLinkMeshCompletionTable());
        pump.SetRequestSourceAcceptance(
            new ZLinkRequestSourceFenceResolver(peers, leases, meshName)
        );

        Assert.Single(await peers.ListLiveMeshNodesAsync(meshName));
        pump.ObserveRequestSourceFence(new(ownerId, 1, rid, 11));

        // Rotate the lease token and descriptor, then observe the mismatched lease read.
        currentLease = new ZLinkLocationOwnerToken(ownerId, 2);
        descriptors = [v2];
        time.Advance(PollingInterval + TimeSpan.FromSeconds(1));
        Assert.False(await leases.IsOwnerTokenLiveAsync(new ZLinkLocationOwnerToken(ownerId, 1)));

        // Next acceptance re-reads descriptor once and adopts token 2.
        descriptorReads = 0;
        var accepted = await pump.AcceptRequestSourceAsync(rid, 11, CancellationToken.None);
        Assert.Equal(new ZLinkServiceWireCodec.RequestSourceFence(ownerId, 2, rid, 11), accepted);
        Assert.Equal(1, Volatile.Read(ref descriptorReads));
    }

    [Fact]
    public async Task TwoConnectedHostsProcessActorAndInstanceSpotMessagesDuringStoreOutage()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationStore(time);
        var outage = new SwitchableProviderStore(backing);
        var sharedStore = new SpotCloseFaultStore(outage);
        await using var server = await SpotCloseHost.StartAsync(
            sharedStore: sharedStore,
            timeProvider: time,
            configureLocations: location =>
            {
                location.PollingInterval = TimeSpan.FromSeconds(2);
                location.RouteCacheMaxAge = TimeSpan.FromSeconds(2);
                location.MessageFollowDuration = TimeSpan.FromSeconds(10);
                location.OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5);
                location.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(3);
                location.OwnerLeaseTtl = TimeSpan.FromSeconds(30);
                location.OwnerLeaseFencingMargin = TimeSpan.FromSeconds(5);
            }
        );
        await using var client = await SpotCloseHost.StartAsync(
            sharedStore: sharedStore,
            timeProvider: time,
            clientOnly: true,
            configureLocations: location =>
            {
                location.PollingInterval = TimeSpan.FromSeconds(2);
                location.RouteCacheMaxAge = TimeSpan.FromSeconds(2);
                location.MessageFollowDuration = TimeSpan.FromSeconds(10);
                location.OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5);
                location.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(3);
                location.OwnerLeaseTtl = TimeSpan.FromSeconds(30);
                location.OwnerLeaseFencingMargin = TimeSpan.FromSeconds(5);
            }
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await client.WaitForPeerAsync(server, deadline.Token);
        await server.WaitForPeerAsync(client, deadline.Token);

        var actorId = await server.CreateActorAsync();
        var firstEntry = await client.GetEntrySpotIdAsync(actorId);
        Assert.False(string.IsNullOrWhiteSpace(firstEntry));

        const string spotId = "store-outage-instance";
        // First request cold-activates on the server; second resolves and caches the Ready route.
        var initialSpot = await client.RequestInstanceAsync(spotId, "cold-activate");
        Assert.Equal("cold-activate", initialSpot.Marker);
        var warmedSpot = await client.RequestInstanceAsync(spotId, "before-outage");
        Assert.Equal("before-outage", warmedSpot.Marker);

        // Take the Location Store offline and advance local time past PollingInterval and
        // RouteCacheMaxAge without exceeding the rule-4 pause threshold (renewInterval + renewTimeout).
        outage.FailAll = true;
        time.Advance(TimeSpan.FromSeconds(3));

        var outageEntry = await client.GetEntrySpotIdAsync(actorId);
        Assert.Equal(firstEntry, outageEntry);

        var outageSpot = await client.RequestInstanceAsync(spotId, "during-outage");
        Assert.Equal("during-outage", outageSpot.Marker);

        // An unknown Instance Spot still fails with Unavailable while the Store is unreachable.
        var unknownError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            client.RequestInstanceAsync("store-outage-unknown", "never")
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, unknownError.Kind);
    }

    [Fact]
    public async Task StoreReplacedClearsRememberedPeerOwnerAndSelfNodeSkipsStore()
    {
        var time = new ManualTimeProvider();
        var confirmedStoreTime = time.GetUtcNow();
        var peerRid = RoutingId.From("peer-replaced");
        var selfRid = RoutingId.From("self-node");
        const string meshName = "mesh";
        var descriptor = new ZLinkMeshNodeDescriptor(
            meshName,
            peerRid,
            5,
            1,
            "tcp://127.0.0.1:7400",
            new Dictionary<string, int>(),
            "plain",
            "peer-owner",
            2,
            time.GetUtcNow()
        );
        var store = SourceRequestOwnerContractTests.SourceOwnerStore.Create(
            [descriptor],
            new ZLinkLocationOwnerToken("peer-owner", 2),
            time
        );
        var storeControl = (SourceRequestOwnerContractTests.SourceOwnerStore)(object)store;
        var options = new ZLinkLocationOptions { PollingInterval = PollingInterval };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var selfFence = new ZLinkServiceWireCodec.RequestSourceFence("self-owner", 9, selfRid, 4);
        var peers = new ZLinkStoreLocationResolvers(store, leases, options: options);
        var pump = new ZLinkMeshDispatchPump(null!, new ZLinkMeshCompletionTable());
        pump.SetRequestSourceAcceptance(
            new ZLinkRequestSourceFenceResolver(
                peers,
                leases,
                meshName,
                localOwner: () => selfFence
            )
        );

        // Self node returns held local owner lease with zero Store reads.
        Assert.Equal(
            selfFence,
            await pump.AcceptRequestSourceAsync(selfRid, 4, CancellationToken.None)
        );
        Assert.Equal(0, storeControl.DescriptorReads);
        Assert.Equal(0, storeControl.LeaseReads);

        // Populate peer owner, then replace the Store: remembered value must be dropped.
        Assert.Single(await peers.ListLiveMeshNodesAsync(meshName));
        Assert.Equal(
            new ZLinkServiceWireCodec.RequestSourceFence("peer-owner", 2, peerRid, 5),
            pump.ResolveRequestSourceFence(peerRid, 5)
        );
        leases.ForgetStore();
        Assert.Null(pump.ResolveRequestSourceFence(peerRid, 5));
    }

    [Fact]
    public async Task ReadyInstanceSpotServesActivationOperationDuringStoreOutage()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationStore(time);
        var outage = new SwitchableProviderStore(backing);
        var sharedStore = new SpotCloseFaultStore(outage);
        await using var server = await SpotCloseHost.StartAsync(
            sharedStore: sharedStore,
            timeProvider: time,
            configureLocations: location =>
            {
                location.PollingInterval = TimeSpan.FromSeconds(2);
                location.RouteCacheMaxAge = TimeSpan.FromSeconds(2);
                location.MessageFollowDuration = TimeSpan.FromSeconds(10);
                location.OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5);
                location.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(3);
                location.OwnerLeaseTtl = TimeSpan.FromSeconds(30);
                location.OwnerLeaseFencingMargin = TimeSpan.FromSeconds(5);
            }
        );

        const string spotId = "ready-local-outage-instance";
        var created = await server.RequestInstanceAsync(spotId, "cold");
        Assert.Equal("cold", created.Marker);

        var nodeRuntime = server.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var payload = ZLinkClientCallCodec.EncodeEnvelopeParts(
            ZLinkClientCallCodec.CreateEnvelope(
                time,
                ZLinkMessageKind.Request,
                SpotCloseHost.MeshName,
                nameof(SpotCloseProbeRequest)
            ),
            new SpotCloseProbeRequest("still-ready"),
            null
        );

        // Take Store offline and invoke local activation directly against the Ready local Spot.
        outage.FailAll = true;
        var terminal = await nodeRuntime.ActivateInstanceSpotLocalAsync(
            new InstanceSpotActivationTarget(
                SpotCloseHost.MeshName,
                nodeRuntime.Node.RoutingId,
                nodeRuntime.Node.MeshStatus().LifecycleGeneration,
                spotId,
                SpotCloseHost.InstanceType,
                "1"
            ),
            nodeRuntime.Node.RoutingId,
            nodeRuntime.Node.MeshStatus().LifecycleGeneration,
            new MeshOperationId(42, 1),
            nodeRuntime.EntrySpotId ?? string.Empty,
            payload.Select(static part => (ReadOnlyMemory<byte>)part.ToArray()).ToArray(),
            request: true,
            checked((ulong)time.GetUtcNow().AddSeconds(5).ToUnixTimeMilliseconds()),
            metadata: null,
            CancellationToken.None
        );
        Assert.Equal(RequestResult.Ok, terminal.Result);
    }

    [Fact]
    public async Task PeerAdmissionPrefetchStartsBeforeFirstMessageAndDoesNotBlockAdmission()
    {
        const string meshName = "prefetch-mesh";
        var localRid = RoutingId.From("prefetch-local");
        var peerRid = RoutingId.From("prefetch-peer");
        var endpoint = $"inproc://prefetch-peer-{Guid.NewGuid():N}";
        const ulong peerGeneration = 7;
        var time = new ManualTimeProvider();
        var confirmedStoreTime = time.GetUtcNow();
        var descriptor = new ZLinkMeshNodeDescriptor(
            meshName,
            peerRid,
            peerGeneration,
            1,
            endpoint,
            new Dictionary<string, int>(),
            "plain",
            "peer-owner",
            3,
            time.GetUtcNow()
        );
        var readStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRead = new TaskCompletionSource<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = GatedPeerStore.Create(
            new ZLinkLocationOwnerToken("peer-owner", 3),
            time,
            () =>
            {
                readStarted.TrySetResult();
                return releaseRead.Task;
            }
        );
        var storeControl = (GatedPeerStore)(object)store;
        var options = new ZLinkLocationOptions { PollingInterval = PollingInterval };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var peers = new ZLinkStoreLocationResolvers(store, leases, options: options);
        var resolver = new ZLinkRequestSourceFenceResolver(peers, leases, meshName);

        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(context, meshName);
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(localRid);
        node.PeerOwnerPrefetchCallback = resolver.Prefetch;
        node.Start();

        var admission = new ZLinkServiceWireCodec.AdmissionRecord(
            meshName,
            ZLinkServiceSecurityIdentity.Plaintext,
            endpoint,
            peerGeneration,
            1,
            new Dictionary<string, uint> { ["worker"] = 1 },
            ZLinkFrameworkRuntimeState.Serving,
            1,
            (byte)ZLinkMeshNodeObjectRole.Server,
            100,
            0,
            0,
            0,
            0,
            null
        );
        node.ConnectPeer(endpoint, peerRid);
        var events = new PollEvent[1];
        Assert.NotEqual(0, poller.Wait(events, TimeSpan.FromSeconds(2)));
        using (var received = Received.Create())
        {
            Assert.True(peer.Recv(received, RecvFlags.DontWait));
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                    RawMeshPeerAdmission.ServiceHead(received.Parts),
                    out var command,
                    out _,
                    out _
                )
            );
            Assert.Equal(
                Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase.Hello,
                command
            );
        }
        var submissions = await node._inboundOperationLane.RunAsync(() =>
            node._inboundOperations.ToArray()
        );
        await Task.WhenAll(submissions).WaitAsync(TimeSpan.FromSeconds(2));

        // Admission must return immediately even while the Store descriptor read stays blocked.
        node.ProcessAdmission(
            peerRid,
            node.ObservePeerRoute(peerRid).SelectedGeneration,
            Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase.Admit,
            admission,
            null
        );
        await readStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(releaseRead.Task.IsCompleted);
        Assert.Equal(1, storeControl.DescriptorReads);

        releaseRead.TrySetResult(new([descriptor], null));
        var fence = await resolver
            .AcceptAsync(null, peerRid, peerGeneration, CancellationToken.None)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            new ZLinkServiceWireCodec.RequestSourceFence("peer-owner", 3, peerRid, peerGeneration),
            fence
        );
        Assert.Equal(1, storeControl.DescriptorReads);
        Assert.Equal(1, storeControl.LeaseReads);
    }

    [Fact]
    public async Task MultipleMeshNodesKeepIndependentLocalOwners()
    {
        var time = new ManualTimeProvider();
        var store = SourceRequestOwnerContractTests.SourceOwnerStore.Create(
            [],
            new ZLinkLocationOwnerToken("unused", 1),
            time
        );
        var storeControl = (SourceRequestOwnerContractTests.SourceOwnerStore)(object)store;
        var options = new ZLinkLocationOptions { PollingInterval = PollingInterval };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var peers = new ZLinkStoreLocationResolvers(store, leases, options: options);

        // Case 1: distinct RIDs across two meshes sharing one lease tracker.
        var ridA = RoutingId.From("mesh-a-node");
        var ridB = RoutingId.From("mesh-b-node");
        var fenceA = new ZLinkServiceWireCodec.RequestSourceFence("owner-a", 1, ridA, 2);
        var fenceB = new ZLinkServiceWireCodec.RequestSourceFence("owner-b", 4, ridB, 5);
        var resolverA = new ZLinkRequestSourceFenceResolver(
            peers,
            leases,
            "mesh-a",
            localOwner: () => fenceA
        );
        var resolverB = new ZLinkRequestSourceFenceResolver(
            peers,
            leases,
            "mesh-b",
            localOwner: () => fenceB
        );
        Assert.Equal(fenceA, await resolverA.AcceptAsync(null, ridA, 2, CancellationToken.None));
        Assert.Equal(fenceB, await resolverB.AcceptAsync(null, ridB, 5, CancellationToken.None));
        Assert.Equal(fenceA, resolverA.TryGetRemembered(ridA, 2));
        Assert.Equal(fenceB, resolverB.TryGetRemembered(ridB, 5));
        Assert.Equal(0, storeControl.DescriptorReads);
        Assert.Equal(0, storeControl.LeaseReads);

        // Case 2: identical RID and lifecycle generation across two meshes must not overwrite each other.
        var sharedRid = RoutingId.From("shared-node");
        var sharedFenceA = new ZLinkServiceWireCodec.RequestSourceFence(
            "owner-a",
            11,
            sharedRid,
            9
        );
        var sharedFenceB = new ZLinkServiceWireCodec.RequestSourceFence(
            "owner-b",
            22,
            sharedRid,
            9
        );
        var sharedResolverA = new ZLinkRequestSourceFenceResolver(
            peers,
            leases,
            "mesh-a",
            localOwner: () => sharedFenceA
        );
        var sharedResolverB = new ZLinkRequestSourceFenceResolver(
            peers,
            leases,
            "mesh-b",
            localOwner: () => sharedFenceB
        );
        Assert.Equal(
            sharedFenceA,
            await sharedResolverA.AcceptAsync(null, sharedRid, 9, CancellationToken.None)
        );
        Assert.Equal(
            sharedFenceB,
            await sharedResolverB.AcceptAsync(null, sharedRid, 9, CancellationToken.None)
        );
        Assert.Equal(sharedFenceA, sharedResolverA.TryGetRemembered(sharedRid, 9));
        Assert.Equal(sharedFenceB, sharedResolverB.TryGetRemembered(sharedRid, 9));
        Assert.Equal(0, storeControl.DescriptorReads);
        Assert.Equal(0, storeControl.LeaseReads);
    }

    [Fact]
    public async Task LeaseReadBeforeForgetStoreDoesNotRepopulateCacheOrTokenExpiries()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var oldToken = await ClaimOwnerAsync(backing, "owner-a");
        var readStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseOldRead = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var blockNext = true;
        var store = BlockingLeaseStore.Create(
            backing,
            "owner-a",
            () =>
            {
                if (!blockNext)
                    return null;
                blockNext = false;
                readStarted.TrySetResult();
                return releaseOldRead.Task;
            }
        );
        var options = new ZLinkLocationOptions { PollingInterval = PollingInterval };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);

        var staleRead = leases.ReadLiveSnapshotAsync("owner-a", CancellationToken.None).AsTask();
        await readStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        leases.ForgetStore();
        releaseOldRead.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                oldToken,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );

        Assert.Null(await staleRead.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(leases.IsObservedTokenUnexpired(oldToken));

        // Release the lease in the backing store: a post-ForgetStore lookup must re-read instead
        // of serving the stale snapshot from cache.
        await backing.ReleaseOwnerLeaseAsync(oldToken);
        Assert.Null(await leases.ReadLiveSnapshotAsync("owner-a", CancellationToken.None));
    }

    [Fact]
    public async Task OlderLeaseReadCompletionReturnsAcceptedNewerSnapshot()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var olderToken = new ZLinkLocationOwnerToken("owner-a", 1);
        var newerToken = new ZLinkLocationOwnerToken("owner-a", 2);
        var firstReadStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseFirstRead = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseSecondRead = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var call = 0;
        var store = BlockingLeaseStore.Create(
            backing,
            "owner-a",
            () =>
            {
                var next = Interlocked.Increment(ref call);
                if (next == 1)
                {
                    firstReadStarted.TrySetResult();
                    return releaseFirstRead.Task;
                }
                return next == 2 ? releaseSecondRead.Task : null;
            }
        );
        var options = new ZLinkLocationOptions { PollingInterval = PollingInterval };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);

        var first = leases.ReadLiveSnapshotAsync("owner-a", CancellationToken.None).AsTask();
        await firstReadStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var second = leases.ReadLiveSnapshotAsync("owner-a", CancellationToken.None).AsTask();

        releaseSecondRead.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                newerToken,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        Assert.Equal(newerToken, (await second.WaitAsync(TimeSpan.FromSeconds(5)))?.Token);

        releaseFirstRead.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                olderToken,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        Assert.Equal(newerToken, (await first.WaitAsync(TimeSpan.FromSeconds(5)))?.Token);
    }

    [Fact]
    public async Task ActorLookupHeldDuringStoreReplacedDoesNotRepopulateOrReturnOldRoute()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var owner = await ClaimOwnerAsync(backing, "owner-a");
        var row = InMemoryLocationStoreTests.Actor("owner-a") with
        {
            ActorId = "actor-store-replaced",
            OwnerNodeRid = RoutingId.From("node-a"),
        };
        var key = new ZLinkActorLocationKey(row.ActorId);
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, row, replace: true)
        );

        var leaseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = BlockingLeaseStore.Create(
            backing,
            owner.OwnerId,
            () =>
            {
                leaseStarted.TrySetResult();
                return releaseLease.Task;
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
        };
        await using var locationRuntime = new ZLinkLocationRuntime(options, store, time);
        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time,
            runtime: locationRuntime
        );

        var lookup = resolvers.ResolveActorRowAsync(key).AsTask();
        await leaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        locationRuntime.ExecutionRight.StoreReplaced();
        leases.ForgetStore();
        releaseLease.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                owner,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );

        Assert.Null(await lookup.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(resolvers.HasCachedActorRoute(key));
    }

    [Fact]
    public async Task ActorLookupHeldOnLeaseDoesNotOverwriteNewerVersionInSameStore()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var ownerB = await ClaimOwnerAsync(backing, "owner-b");
        var rowV1 = InMemoryLocationStoreTests.Actor("owner-a") with
        {
            ActorId = "actor-same-store-race",
            OwnerNodeRid = RoutingId.From("node-a"),
        };
        var key = new ZLinkActorLocationKey(rowV1.ActorId);
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, rowV1, replace: true)
        );

        var ownerALeaseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseOwnerALease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var failReads = false;
        var store = OutageProxy.Create(
            backing,
            onReadAuthority: () =>
            {
                if (failReads)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "store offline",
                        innerException: new IOException("connection reset")
                    );
            },
            onReadLease: () =>
            {
                if (failReads)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "lease store offline",
                        innerException: new IOException("connection reset")
                    );
            }
        );
        var gatedStore = BlockingLeaseStore.Create(
            store,
            ownerA.OwnerId,
            () =>
            {
                if (failReads)
                    return null;
                ownerALeaseStarted.TrySetResult();
                return releaseOwnerALease.Task;
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(gatedStore, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            gatedStore,
            leases,
            options: options,
            timeProvider: time
        );

        // Start lookup A reading v1 and hold only owner-a's lease read.
        var lookupA = resolvers.ResolveActorRowAsync(key).AsTask();
        await ownerALeaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Publish v2 on owner-b / node-b in the same Store and complete lookup B.
        var rowV2 = rowV1 with
        {
            OwnerId = ownerB.OwnerId,
            OwnerNodeRid = RoutingId.From("node-b"),
            LeaseGeneration = ownerB.LeaseGeneration,
        };
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, rowV2, replace: true)
        );
        var resultB = await resolvers
            .ResolveActorRowAsync(key)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(resultB);
        Assert.Equal(RoutingId.From("node-b"), resultB.OwnerNodeRid);

        // Release A's valid lease response for the old host; A still returns its live v1 read
        // without overwriting v2 in cache.
        releaseOwnerALease.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        var resultA = await lookupA.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(resultA);
        Assert.Equal(RoutingId.From("node-a"), resultA.OwnerNodeRid);

        // During a subsequent Store outage past RouteCacheMaxAge, v2 must remain intact.
        time.Advance(TimeSpan.FromSeconds(3));
        failReads = true;
        var duringOutage = await resolvers
            .ResolveActorRowAsync(key)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(duringOutage);
        Assert.Equal(RoutingId.From("node-b"), duringOutage.OwnerNodeRid);
    }

    [Fact]
    public async Task ActorLookupHeldOnLeaseWithDifferentObservedVersionReturnsLiveResultWithoutCaching()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var ownerB = await ClaimOwnerAsync(backing, "owner-b");
        var rowV1 = InMemoryLocationStoreTests.Actor("owner-a") with
        {
            ActorId = "actor-observe-suppresses-cache",
            OwnerNodeRid = RoutingId.From("node-a"),
        };
        var key = new ZLinkActorLocationKey(rowV1.ActorId);
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, rowV1, replace: true)
        );

        var leaseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = BlockingLeaseStore.Create(
            backing,
            ownerA.OwnerId,
            () =>
            {
                leaseStarted.TrySetResult();
                return releaseLease.Task;
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        var lookupA = resolvers.ResolveActorRowWithStatusAsync(key).AsTask();
        await leaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var rowV2 = rowV1 with
        {
            OwnerId = ownerB.OwnerId,
            OwnerNodeRid = RoutingId.From("node-b"),
            LeaseGeneration = ownerB.LeaseGeneration,
        };
        var v2Snapshot = Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, rowV2, replace: true)
        );
        await resolvers.ObserveAuthorityAsync(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(key.ActorId),
            v2Snapshot.StoreVersion
        );

        releaseLease.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );

        var resultA = await lookupA.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            (ZLinkLocationResolutionKind.Ready, RoutingId.From("node-a")),
            (resultA.Kind, resultA.Row?.OwnerNodeRid)
        );
        Assert.False(resolvers.HasCachedActorRoute(key));

        var followUp = await resolvers
            .ResolveActorRowWithStatusAsync(key)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            (ZLinkLocationResolutionKind.Ready, RoutingId.From("node-b")),
            (followUp.Kind, followUp.Row?.OwnerNodeRid)
        );
        Assert.True(resolvers.HasCachedActorRoute(key));
    }

    [Fact]
    public async Task ActorLookupHeldOnLeaseWithObservedMissingReturnsLiveResultWithoutCaching()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var rowV1 = InMemoryLocationStoreTests.Actor("owner-a") with
        {
            ActorId = "actor-missing-observe-suppresses-cache",
            OwnerNodeRid = RoutingId.From("node-a"),
        };
        var key = new ZLinkActorLocationKey(rowV1.ActorId);
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, rowV1, replace: true)
        );

        var leaseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = BlockingLeaseStore.Create(
            backing,
            ownerA.OwnerId,
            () =>
            {
                leaseStarted.TrySetResult();
                return releaseLease.Task;
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        var lookupA = resolvers.ResolveActorRowWithStatusAsync(key).AsTask();
        await leaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await resolvers.ObserveAuthorityAsync(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(key.ActorId),
            storeVersion: null
        );

        releaseLease.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );

        var resultA = await lookupA.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            (ZLinkLocationResolutionKind.Ready, RoutingId.From("node-a")),
            (resultA.Kind, resultA.Row?.OwnerNodeRid)
        );
        Assert.False(resolvers.HasCachedActorRoute(key));
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task ActorConcurrentSameVersionLookupKeepsFirstLookupReady(
        bool completePeer,
        bool cacheEnabled
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var rowV1 = InMemoryLocationStoreTests.Actor("owner-a") with
        {
            ActorId = $"actor-same-version-{completePeer}-{cacheEnabled}",
            OwnerNodeRid = RoutingId.From("node-a"),
        };
        var key = new ZLinkActorLocationKey(rowV1.ActorId);
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, rowV1, replace: true)
        );

        var leaseAStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLeaseA = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var leaseBStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLeaseB = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var call = 0;
        var store = BlockingLeaseStore.Create(
            backing,
            ownerA.OwnerId,
            () =>
            {
                var next = Interlocked.Increment(ref call);
                if (next == 1)
                {
                    leaseAStarted.TrySetResult();
                    return releaseLeaseA.Task;
                }
                if (next == 2 && !completePeer)
                {
                    leaseBStarted.TrySetResult();
                    return releaseLeaseB.Task;
                }
                return null;
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = cacheEnabled ? TimeSpan.FromSeconds(5) : TimeSpan.Zero,
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        var lookupA = resolvers.ResolveActorRowWithStatusAsync(key).AsTask();
        await leaseAStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        if (completePeer)
        {
            var resultB = await resolvers
                .ResolveActorRowWithStatusAsync(key)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(resultB.Row);
            Assert.Equal(ZLinkLocationResolutionKind.Ready, resultB.Kind);
            Assert.Equal(RoutingId.From("node-a"), resultB.Row.OwnerNodeRid);
        }
        else
        {
            using var cancelB = new CancellationTokenSource();
            var lookupB = resolvers.ResolveActorRowWithStatusAsync(key, cancelB.Token).AsTask();
            await leaseBStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            cancelB.Cancel();
            releaseLeaseB.TrySetCanceled(cancelB.Token);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                lookupB.WaitAsync(TimeSpan.FromSeconds(5))
            );
        }

        releaseLeaseA.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        var resultA = await lookupA.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(resultA.Row);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, resultA.Kind);
        Assert.Equal(RoutingId.From("node-a"), resultA.Row.OwnerNodeRid);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task SpotConcurrentSameVersionLookupKeepsFirstLookupReady(
        bool completePeer,
        bool cacheEnabled
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var rowV1 = InMemoryLocationStoreTests.Spot(
            "owner-a",
            $"spot-same-version-{completePeer}-{cacheEnabled}"
        ) with
        {
            OwnerNodeRid = RoutingId.From("node-a"),
        };
        var key = new ZLinkSpotLocationKey(rowV1.SpotId);
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishSpotAsync(backing, rowV1, replace: true)
        );

        var leaseAStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLeaseA = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var leaseBStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLeaseB = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var call = 0;
        var store = BlockingLeaseStore.Create(
            backing,
            ownerA.OwnerId,
            () =>
            {
                var next = Interlocked.Increment(ref call);
                if (next == 1)
                {
                    leaseAStarted.TrySetResult();
                    return releaseLeaseA.Task;
                }
                if (next == 2 && !completePeer)
                {
                    leaseBStarted.TrySetResult();
                    return releaseLeaseB.Task;
                }
                return null;
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = cacheEnabled ? TimeSpan.FromSeconds(5) : TimeSpan.Zero,
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        var lookupA = resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await leaseAStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        if (completePeer)
        {
            var resultB = await resolvers
                .ResolveSpotRowWithStatusAsync(key)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(resultB.Row);
            Assert.Equal(ZLinkLocationResolutionKind.Ready, resultB.Kind);
            Assert.Equal(RoutingId.From("node-a"), resultB.Row.OwnerNodeRid);
        }
        else
        {
            using var cancelB = new CancellationTokenSource();
            var lookupB = resolvers.ResolveSpotRowWithStatusAsync(key, cancelB.Token).AsTask();
            await leaseBStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            cancelB.Cancel();
            releaseLeaseB.TrySetCanceled(cancelB.Token);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                lookupB.WaitAsync(TimeSpan.FromSeconds(5))
            );
        }

        releaseLeaseA.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        var resultA = await lookupA.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(resultA.Row);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, resultA.Kind);
        Assert.Equal(RoutingId.From("node-a"), resultA.Row.OwnerNodeRid);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task ActorLookupStartedBeforePeerReadReturnsLiveMovedVersion(
        bool versionChanges,
        bool cacheEnabled
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var ownerB = await ClaimOwnerAsync(backing, "owner-b");
        var v1 = InMemoryLocationStoreTests.Actor("owner-a") with
        {
            ActorId = $"actor-moved-before-read-{versionChanges}-{cacheEnabled}",
            OwnerNodeRid = RoutingId.From("node-a"),
            LeaseGeneration = ownerA.LeaseGeneration,
        };
        var key = new ZLinkActorLocationKey(v1.ActorId);
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, v1, replace: true)
        );
        var store = GatedAuthorityReadStore.Create(backing);
        var gate = (GatedAuthorityReadStore)(object)store;
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = cacheEnabled ? TimeSpan.FromSeconds(5) : TimeSpan.Zero,
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        // B starts first; its Store read has not been answered yet.
        gate.HoldNextRead = true;
        var lookupB = resolvers.ResolveActorRowWithStatusAsync(key).AsTask();
        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // A starts and finishes on v1.
        var a = await resolvers
            .ResolveActorRowWithStatusAsync(key)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(ZLinkLocationResolutionKind.Ready, a.Kind);
        Assert.Equal("node-a", a.Row?.OwnerNodeRid.ToString());

        // Another host moves the Actor without notifying this host.
        store.AuthorityObservedAsync = null;
        if (versionChanges)
            Assert.NotNull(
                await AuthorityLocationTestFixture.PublishActorAsync(
                    backing,
                    v1 with
                    {
                        OwnerId = ownerB.OwnerId,
                        OwnerNodeRid = RoutingId.From("node-b"),
                        LeaseGeneration = ownerB.LeaseGeneration,
                    },
                    replace: true
                )
            );
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        gate.Release.TrySetResult();
        var b = await lookupB.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            (ZLinkLocationResolutionKind.Ready, versionChanges ? "node-b" : "node-a"),
            (b.Kind, b.Row?.OwnerNodeRid.ToString())
        );
        var expectCached = cacheEnabled && !versionChanges;
        Assert.Equal(expectCached, resolvers.HasCachedActorRoute(key));

        var readsBeforeFollowUp = gate.ReadCount;
        var followUp = await resolvers
            .ResolveActorRowWithStatusAsync(key)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            (ZLinkLocationResolutionKind.Ready, versionChanges ? "node-b" : "node-a"),
            (followUp.Kind, followUp.Row?.OwnerNodeRid.ToString())
        );
        Assert.Equal(expectCached ? 0 : 1, gate.ReadCount - readsBeforeFollowUp);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task SpotLookupStartedBeforePeerReadReturnsLiveMovedVersion(
        bool versionChanges,
        bool cacheEnabled
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var ownerB = await ClaimOwnerAsync(backing, "owner-b");
        var v1 = InMemoryLocationStoreTests.Spot(
            "owner-a",
            $"spot-moved-before-read-{versionChanges}-{cacheEnabled}"
        ) with
        {
            OwnerNodeRid = RoutingId.From("node-a"),
            LeaseGeneration = ownerA.LeaseGeneration,
        };
        var key = new ZLinkSpotLocationKey(v1.SpotId);
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishSpotAsync(backing, v1, replace: true)
        );
        var store = GatedAuthorityReadStore.Create(backing);
        var gate = (GatedAuthorityReadStore)(object)store;
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = cacheEnabled ? TimeSpan.FromSeconds(5) : TimeSpan.Zero,
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        // B starts first; its Store read has not been answered yet.
        gate.HoldNextRead = true;
        var lookupB = resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Task<(
            ZLinkResolvedSpotLocation? Row,
            ZLinkLocationResolutionKind Kind,
            ZLinkAuthoritySnapshot? Authority
        )>? lookupA = null;
        if (cacheEnabled)
        {
            // With caching enabled, A coalesces onto B's in-flight read (single-flight).
            lookupA = resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        }
        else
        {
            // With caching disabled, A starts its own Store read and finishes on v1.
            var aDirect = await resolvers
                .ResolveSpotRowWithStatusAsync(key)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ZLinkLocationResolutionKind.Ready, aDirect.Kind);
            Assert.Equal("node-a", aDirect.Row?.OwnerNodeRid.ToString());
        }

        // Another host moves the Spot without notifying this host.
        store.AuthorityObservedAsync = null;
        if (versionChanges)
            Assert.NotNull(
                await AuthorityLocationTestFixture.PublishSpotAsync(
                    backing,
                    v1 with
                    {
                        OwnerId = ownerB.OwnerId,
                        OwnerNodeRid = RoutingId.From("node-b"),
                        LeaseGeneration = ownerB.LeaseGeneration,
                    },
                    replace: true
                )
            );
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        gate.Release.TrySetResult();
        var b = await lookupB.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            (ZLinkLocationResolutionKind.Ready, versionChanges ? "node-b" : "node-a"),
            (b.Kind, b.Row?.OwnerNodeRid.ToString())
        );
        if (lookupA is not null)
        {
            var aJoined = await lookupA.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, versionChanges ? "node-b" : "node-a"),
                (aJoined.Kind, aJoined.Row?.OwnerNodeRid.ToString())
            );
            Assert.Equal(1, gate.ReadCount);
        }

        var readsBeforeFollowUp = gate.ReadCount;
        var followUp = await resolvers
            .ResolveSpotRowWithStatusAsync(key)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            (ZLinkLocationResolutionKind.Ready, versionChanges ? "node-b" : "node-a"),
            (followUp.Kind, followUp.Row?.OwnerNodeRid.ToString())
        );
        var expectCached = cacheEnabled;
        Assert.Equal(expectCached ? 0 : 1, gate.ReadCount - readsBeforeFollowUp);
    }

    [Theory]
    [InlineData("actor", true)]
    [InlineData("actor", false)]
    [InlineData("spot", true)]
    [InlineData("spot", false)]
    public async Task LookupHeldAfterReadWithPeerReadDifferentVersionReturnsBothLiveResults(
        string objectKind,
        bool cacheEnabled
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var ownerB = await ClaimOwnerAsync(backing, "owner-b");
        var id = $"held-peer-read-v2-{objectKind}-{cacheEnabled}";
        ZLinkAuthoritySnapshot v1Snapshot;
        if (objectKind == "actor")
        {
            var rowV1 = InMemoryLocationStoreTests.Actor("owner-a") with
            {
                ActorId = id,
                OwnerNodeRid = RoutingId.From("node-a"),
                LeaseGeneration = ownerA.LeaseGeneration,
            };
            v1Snapshot = Assert.IsType<ZLinkAuthoritySnapshot>(
                await AuthorityLocationTestFixture.PublishActorAsync(backing, rowV1, replace: true)
            );
        }
        else
        {
            var rowV1 = InMemoryLocationStoreTests.Spot("owner-a", id) with
            {
                OwnerNodeRid = RoutingId.From("node-a"),
                LeaseGeneration = ownerA.LeaseGeneration,
            };
            v1Snapshot = Assert.IsType<ZLinkAuthoritySnapshot>(
                await AuthorityLocationTestFixture.PublishSpotAsync(backing, rowV1, replace: true)
            );
        }

        var leaseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var leaseGated = BlockingLeaseStore.Create(
            backing,
            ownerA.OwnerId,
            () =>
            {
                leaseStarted.TrySetResult();
                return releaseLease.Task;
            }
        );
        var store = GatedAuthorityReadStore.Create(leaseGated);
        var gate = (GatedAuthorityReadStore)(object)store;
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = cacheEnabled ? TimeSpan.FromSeconds(5) : TimeSpan.Zero,
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        var lookupB =
            objectKind == "actor"
                ? resolvers
                    .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    )
                : resolvers
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    );
        await leaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Move to v2 without firing AuthorityObservedAsync; A discovers v2 via Store read only.
        store.AuthorityObservedAsync = null;
        ZLinkAuthoritySnapshot v2Snapshot;
        if (objectKind == "actor")
        {
            var rowV1 = InMemoryLocationStoreTests.Actor("owner-a") with
            {
                ActorId = id,
                OwnerNodeRid = RoutingId.From("node-a"),
                LeaseGeneration = ownerA.LeaseGeneration,
            };
            v2Snapshot = Assert.IsType<ZLinkAuthoritySnapshot>(
                await AuthorityLocationTestFixture.PublishActorAsync(
                    backing,
                    rowV1 with
                    {
                        OwnerId = ownerB.OwnerId,
                        OwnerNodeRid = RoutingId.From("node-b"),
                        LeaseGeneration = ownerB.LeaseGeneration,
                    },
                    replace: true
                )
            );
        }
        else
        {
            var rowV1 = InMemoryLocationStoreTests.Spot("owner-a", id) with
            {
                OwnerNodeRid = RoutingId.From("node-a"),
                LeaseGeneration = ownerA.LeaseGeneration,
            };
            v2Snapshot = Assert.IsType<ZLinkAuthoritySnapshot>(
                await AuthorityLocationTestFixture.PublishSpotAsync(
                    backing,
                    rowV1 with
                    {
                        OwnerId = ownerB.OwnerId,
                        OwnerNodeRid = RoutingId.From("node-b"),
                        LeaseGeneration = ownerB.LeaseGeneration,
                    },
                    replace: true
                )
            );
        }
        Assert.NotEqual(v1Snapshot.StoreVersion, v2Snapshot.StoreVersion);
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        if (objectKind == "actor")
        {
            var a = await resolvers
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (a.Kind, a.Row?.OwnerNodeRid.ToString())
            );
        }
        else
        {
            var a = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (a.Kind, a.Row?.OwnerNodeRid.ToString())
            );
        }

        var readsBeforeRelease = gate.ReadCount;
        releaseLease.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        var b = await lookupB.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(b.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, b.Kind);
        Assert.Equal("node-a", b.Node);

        // B must not insert v1 over A's cache entry.
        if (objectKind == "actor")
        {
            var actorKey = new ZLinkActorLocationKey(id);
            Assert.Equal(cacheEnabled, resolvers.HasCachedActorRoute(actorKey));
            var followUp = await resolvers
                .ResolveActorRowWithStatusAsync(actorKey)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (followUp.Kind, followUp.Row?.OwnerNodeRid.ToString())
            );
        }
        else
        {
            var followUp = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (followUp.Kind, followUp.Row?.OwnerNodeRid.ToString())
            );
        }
        Assert.Equal(cacheEnabled ? 0 : 1, gate.ReadCount - readsBeforeRelease);
    }

    [Theory]
    [InlineData("actor", true)]
    [InlineData("spot", true)]
    [InlineData("spot", false)]
    public async Task OverlappingSameGenerationDifferentVersionLookupsReturnReadyWithoutStaleCache(
        string objectKind,
        bool cacheEnabled
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var id = $"same-gen-diff-version-{objectKind}-{cacheEnabled}";
        var authorityKey =
            objectKind == "actor"
                ? ZLinkActorAuthorityPayloadCodec.AuthorityKey(id)
                : ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(id);
        var v1Snapshot =
            objectKind == "actor"
                ? Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishActorAsync(
                        backing,
                        InMemoryLocationStoreTests.Actor("owner-a") with
                        {
                            ActorId = id,
                            OwnerNodeRid = RoutingId.From("node-a"),
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                )
                : Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishSpotAsync(
                        backing,
                        InMemoryLocationStoreTests.Spot("owner-a", id) with
                        {
                            OwnerNodeRid = RoutingId.From("node-a"),
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                );

        var leaseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var holdOnce = 1;
        var leaseGated = BlockingLeaseStore.Create(
            backing,
            ownerA.OwnerId,
            () =>
            {
                if (Interlocked.Exchange(ref holdOnce, 0) != 1)
                    return null;
                leaseStarted.TrySetResult();
                return releaseLease.Task;
            }
        );
        var store = GatedAuthorityReadStore.Create(leaseGated);
        var gate = (GatedAuthorityReadStore)(object)store;
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = cacheEnabled ? TimeSpan.FromSeconds(5) : TimeSpan.Zero,
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        // First overlap: B reads v1 and holds on lease while A reads v1' (same gen, new StoreVersion).
        var lookupB =
            objectKind == "actor"
                ? resolvers
                    .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    )
                : resolvers
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    );
        await leaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        store.AuthorityObservedAsync = null;
        var updated = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await backing.CompareExchangeAuthorityAsync(
                authorityKey,
                v1Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    v1Snapshot.Payload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );
        Assert.Equal(v1Snapshot.ObjectGeneration, updated.Snapshot.ObjectGeneration);
        Assert.Equal(
            v1Snapshot.AuthorityOwnerGeneration,
            updated.Snapshot.AuthorityOwnerGeneration
        );
        Assert.NotEqual(v1Snapshot.StoreVersion, updated.Snapshot.StoreVersion);
        store.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;

        if (objectKind == "actor")
        {
            var a = await resolvers
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-a"),
                (a.Kind, a.Row?.OwnerNodeRid.ToString())
            );
        }
        else
        {
            var a = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-a"),
                (a.Kind, a.Row?.OwnerNodeRid.ToString())
            );
        }

        releaseLease.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        var b = await lookupB.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(b.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, b.Kind);
        Assert.Equal("node-a", b.Node);

        // Second overlap: delayed v1 notification arrives after v1' is observed; both return Ready
        // and neither leaves a stale route in cache.
        var notifyPaused = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseNotify = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var holdNotifyOnce = 1;
        store.AuthorityObservedAsync = async (key, version) =>
        {
            if (
                version == updated.Snapshot.StoreVersion
                && Interlocked.Exchange(ref holdNotifyOnce, 0) == 1
            )
            {
                notifyPaused.TrySetResult();
                await releaseNotify.Task.ConfigureAwait(false);
            }
            await resolvers.ObserveAuthorityAsync(key, version).ConfigureAwait(false);
        };

        // Evict cache and test overlapping read notifications with Preserve version bump.
        await resolvers.ObserveAuthorityAsync(authorityKey, "different-opaque-version");
        var delayedRead =
            objectKind == "actor"
                ? resolvers
                    .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    )
                : resolvers
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    );
        await notifyPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var savedObserved = store.AuthorityObservedAsync;
        store.AuthorityObservedAsync = null;
        var updated2 = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await backing.CompareExchangeAuthorityAsync(
                authorityKey,
                updated.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    updated.Snapshot.Payload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );
        Assert.Equal(updated.Snapshot.ObjectGeneration, updated2.Snapshot.ObjectGeneration);
        Assert.Equal(
            updated.Snapshot.AuthorityOwnerGeneration,
            updated2.Snapshot.AuthorityOwnerGeneration
        );
        Assert.NotEqual(updated.Snapshot.StoreVersion, updated2.Snapshot.StoreVersion);
        store.AuthorityObservedAsync = savedObserved;
        if (objectKind == "spot" && cacheEnabled)
            await resolvers.ObserveAuthorityAsync(authorityKey, updated2.Snapshot.StoreVersion);

        if (objectKind == "actor")
        {
            var concurrent = await resolvers
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-a"),
                (concurrent.Kind, concurrent.Row?.OwnerNodeRid.ToString())
            );
        }
        else
        {
            var concurrent = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-a"),
                (concurrent.Kind, concurrent.Row?.OwnerNodeRid.ToString())
            );
        }

        releaseNotify.TrySetResult();
        var delayedResult = await delayedRead.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(delayedResult.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, delayedResult.Kind);
        Assert.Equal("node-a", delayedResult.Node);

        if (objectKind == "actor")
            Assert.False(resolvers.HasCachedActorRoute(new ZLinkActorLocationKey(id)));
        var readsBeforeFollowUp = gate.ReadCount;
        if (objectKind == "actor")
        {
            var followUp = await resolvers
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ZLinkLocationResolutionKind.Ready, followUp.Kind);
        }
        else
        {
            var followUp = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ZLinkLocationResolutionKind.Ready, followUp.Kind);
        }
        Assert.Equal(1, gate.ReadCount - readsBeforeFollowUp);
    }

    [Theory]
    [InlineData("actor")]
    [InlineData("spot")]
    public async Task LookupHeldAfterReadNotificationWithPeerMovedVersionReturnsLiveResultWithoutCachingStaleRoute(
        string objectKind
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var ownerB = await ClaimOwnerAsync(backing, "owner-b");
        var id = $"held-after-notify-v2-{objectKind}";
        var v1Snapshot =
            objectKind == "actor"
                ? Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishActorAsync(
                        backing,
                        InMemoryLocationStoreTests.Actor("owner-a") with
                        {
                            ActorId = id,
                            OwnerNodeRid = RoutingId.From("node-a"),
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                )
                : Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishSpotAsync(
                        backing,
                        InMemoryLocationStoreTests.Spot("owner-a", id) with
                        {
                            OwnerNodeRid = RoutingId.From("node-a"),
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                );

        var store = GatedAuthorityReadStore.Create(backing);
        var gate = (GatedAuthorityReadStore)(object)store;
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        var notified = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdOnce = 1;
        store.AuthorityObservedAsync = async (authorityKey, storeVersion) =>
        {
            await resolvers.ObserveAuthorityAsync(authorityKey, storeVersion).ConfigureAwait(false);
            if (
                storeVersion == v1Snapshot.StoreVersion
                && Interlocked.Exchange(ref holdOnce, 0) == 1
            )
            {
                notified.TrySetResult();
                await release.Task.ConfigureAwait(false);
            }
        };

        var lookupB =
            objectKind == "actor"
                ? resolvers
                    .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    )
                : resolvers
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    );
        await notified.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Move to v2 without firing local write observation; A reads and caches v2.
        var savedObserved = store.AuthorityObservedAsync;
        store.AuthorityObservedAsync = null;
        var v2Snapshot =
            objectKind == "actor"
                ? Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishActorAsync(
                        backing,
                        InMemoryLocationStoreTests.Actor("owner-a") with
                        {
                            ActorId = id,
                            OwnerId = ownerB.OwnerId,
                            OwnerNodeRid = RoutingId.From("node-b"),
                            LeaseGeneration = ownerB.LeaseGeneration,
                        },
                        replace: true
                    )
                )
                : Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishSpotAsync(
                        backing,
                        InMemoryLocationStoreTests.Spot("owner-a", id) with
                        {
                            OwnerId = ownerB.OwnerId,
                            OwnerNodeRid = RoutingId.From("node-b"),
                            LeaseGeneration = ownerB.LeaseGeneration,
                        },
                        replace: true
                    )
                );
        Assert.NotEqual(v1Snapshot.StoreVersion, v2Snapshot.StoreVersion);
        store.AuthorityObservedAsync = savedObserved;

        if (objectKind == "actor")
        {
            var a = await resolvers
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (a.Kind, a.Row?.OwnerNodeRid.ToString())
            );
        }
        else
        {
            var a = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (a.Kind, a.Row?.OwnerNodeRid.ToString())
            );
        }

        var readsBeforeRelease = gate.ReadCount;
        release.TrySetResult();
        var b = await lookupB.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(b.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, b.Kind);
        Assert.Equal("node-a", b.Node);

        // Opaque StoreVersion mismatch evicts the cached entry and blocks B from caching v1;
        // the next lookup reads v2 cleanly from the Store.
        if (objectKind == "actor")
        {
            var actorKey = new ZLinkActorLocationKey(id);
            Assert.False(resolvers.HasCachedActorRoute(actorKey));
            var followUp = await resolvers
                .ResolveActorRowWithStatusAsync(actorKey)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (followUp.Kind, followUp.Row?.OwnerNodeRid.ToString())
            );
        }
        else
        {
            var followUp = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (followUp.Kind, followUp.Row?.OwnerNodeRid.ToString())
            );
        }
        Assert.Equal(1, gate.ReadCount - readsBeforeRelease);
    }

    [Theory]
    [InlineData("actor")]
    [InlineData("spot")]
    public async Task LookupHeldAfterReadNotificationWithPeerMissingReturnsLiveResultWithoutCaching(
        string objectKind
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var id = $"held-after-notify-missing-{objectKind}";
        var authorityKey =
            objectKind == "actor"
                ? ZLinkActorAuthorityPayloadCodec.AuthorityKey(id)
                : ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(id);
        var v1Snapshot =
            objectKind == "actor"
                ? Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishActorAsync(
                        backing,
                        InMemoryLocationStoreTests.Actor("owner-a") with
                        {
                            ActorId = id,
                            OwnerNodeRid = RoutingId.From("node-a"),
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                )
                : Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishSpotAsync(
                        backing,
                        InMemoryLocationStoreTests.Spot("owner-a", id) with
                        {
                            OwnerNodeRid = RoutingId.From("node-a"),
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                );

        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(backing, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            backing,
            leases,
            options: options,
            timeProvider: time
        );
        var notified = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdOnce = 1;
        backing.AuthorityObservedAsync = async (key, storeVersion) =>
        {
            await resolvers.ObserveAuthorityAsync(key, storeVersion).ConfigureAwait(false);
            if (
                storeVersion == v1Snapshot.StoreVersion
                && Interlocked.Exchange(ref holdOnce, 0) == 1
            )
            {
                notified.TrySetResult();
                await release.Task.ConfigureAwait(false);
            }
        };

        var lookupB =
            objectKind == "actor"
                ? resolvers
                    .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    )
                : resolvers
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    );
        await notified.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var savedObserved = backing.AuthorityObservedAsync;
        backing.AuthorityObservedAsync = null;
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await backing.CompareExchangeAuthorityAsync(
                authorityKey,
                v1Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        backing.AuthorityObservedAsync = savedObserved;

        if (objectKind == "actor")
        {
            var a = await resolvers
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Null(a.Row);
            Assert.Equal(ZLinkLocationResolutionKind.Missing, a.Kind);
        }
        else
        {
            var a = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Null(a.Row);
            Assert.Equal(ZLinkLocationResolutionKind.Missing, a.Kind);
        }

        release.TrySetResult();
        var b = await lookupB.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(b.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, b.Kind);
        Assert.Equal("node-a", b.Node);

        if (objectKind == "actor")
        {
            Assert.False(resolvers.HasCachedActorRoute(new ZLinkActorLocationKey(id)));
            var followUp = await resolvers
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Null(followUp.Row);
            Assert.Equal(ZLinkLocationResolutionKind.Missing, followUp.Kind);
        }
        else
        {
            var followUp = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Null(followUp.Row);
            Assert.Equal(ZLinkLocationResolutionKind.Missing, followUp.Kind);
        }
    }

    [Theory]
    [InlineData("actor", true)]
    [InlineData("spot", true)]
    [InlineData("actor", false)]
    [InlineData("spot", false)]
    public async Task LookupHeldBeforeReadNotificationWithOlderVersionReturnsLiveResultWithoutCachingStaleRoute(
        string objectKind,
        bool cacheEnabled
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var ownerB = await ClaimOwnerAsync(backing, "owner-b");
        var id = $"held-before-notify-v1-{objectKind}-{cacheEnabled}";
        var v1Snapshot =
            objectKind == "actor"
                ? Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishActorAsync(
                        backing,
                        InMemoryLocationStoreTests.Actor("owner-a") with
                        {
                            ActorId = id,
                            OwnerNodeRid = RoutingId.From("node-a"),
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                )
                : Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishSpotAsync(
                        backing,
                        InMemoryLocationStoreTests.Spot("owner-a", id) with
                        {
                            OwnerNodeRid = RoutingId.From("node-a"),
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                );

        var store = GatedAuthorityReadStore.Create(backing);
        var gate = (GatedAuthorityReadStore)(object)store;
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = cacheEnabled ? TimeSpan.FromSeconds(5) : TimeSpan.Zero,
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        var paused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdOnce = 1;
        store.AuthorityObservedAsync = async (authorityKey, storeVersion) =>
        {
            if (
                storeVersion == v1Snapshot.StoreVersion
                && Interlocked.Exchange(ref holdOnce, 0) == 1
            )
            {
                paused.TrySetResult();
                await release.Task.ConfigureAwait(false);
            }
            await resolvers.ObserveAuthorityAsync(authorityKey, storeVersion).ConfigureAwait(false);
        };

        var lookupB =
            objectKind == "actor"
                ? resolvers
                    .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    )
                : resolvers
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Node: t.Result.Row?.OwnerNodeRid.ToString()
                            ),
                        TaskScheduler.Default
                    );
        await paused.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var savedObserved = store.AuthorityObservedAsync;
        store.AuthorityObservedAsync = null;
        var v2Snapshot =
            objectKind == "actor"
                ? Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishActorAsync(
                        backing,
                        InMemoryLocationStoreTests.Actor("owner-a") with
                        {
                            ActorId = id,
                            OwnerId = ownerB.OwnerId,
                            OwnerNodeRid = RoutingId.From("node-b"),
                            LeaseGeneration = ownerB.LeaseGeneration,
                        },
                        replace: true
                    )
                )
                : Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishSpotAsync(
                        backing,
                        InMemoryLocationStoreTests.Spot("owner-a", id) with
                        {
                            OwnerId = ownerB.OwnerId,
                            OwnerNodeRid = RoutingId.From("node-b"),
                            LeaseGeneration = ownerB.LeaseGeneration,
                        },
                        replace: true
                    )
                );
        Assert.NotEqual(v1Snapshot.StoreVersion, v2Snapshot.StoreVersion);
        store.AuthorityObservedAsync = savedObserved;
        if (objectKind == "spot" && cacheEnabled)
            await resolvers.ObserveAuthorityAsync(
                ZLinkAuthorityKeyCodec.EncodeSpot(id),
                v2Snapshot.StoreVersion
            );

        if (objectKind == "actor")
        {
            var a = await resolvers
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (a.Kind, a.Row?.OwnerNodeRid.ToString())
            );
        }
        else
        {
            var a = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (a.Kind, a.Row?.OwnerNodeRid.ToString())
            );
        }

        var readsBeforeRelease = gate.ReadCount;
        release.TrySetResult();
        var b = await lookupB.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(b.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, b.Kind);
        Assert.Equal("node-a", b.Node);

        if (objectKind == "actor")
            Assert.False(resolvers.HasCachedActorRoute(new ZLinkActorLocationKey(id)));

        if (objectKind == "actor")
        {
            var followUp = await resolvers
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (followUp.Kind, followUp.Row?.OwnerNodeRid.ToString())
            );
        }
        else
        {
            var followUp = await resolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (ZLinkLocationResolutionKind.Ready, "node-b"),
                (followUp.Kind, followUp.Row?.OwnerNodeRid.ToString())
            );
        }
        Assert.Equal(1, gate.ReadCount - readsBeforeRelease);
    }

    [Theory]
    [InlineData("actor", true)]
    [InlineData("spot", true)]
    [InlineData("spot", false)]
    public async Task LookupHeldBeforeReadNotificationWithOlderVersionDoesNotCacheOrInvalidateNewerRead(
        string objectKind,
        bool cacheEnabled
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var ownerB = await ClaimOwnerAsync(backing, "owner-b");
        var id = $"held-before-notify-v1-pending-lease-{objectKind}-{cacheEnabled}";
        var v1Snapshot =
            objectKind == "actor"
                ? Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishActorAsync(
                        backing,
                        InMemoryLocationStoreTests.Actor("owner-a") with
                        {
                            ActorId = id,
                            OwnerNodeRid = RoutingId.From("node-a"),
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                )
                : Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishSpotAsync(
                        backing,
                        InMemoryLocationStoreTests.Spot("owner-a", id) with
                        {
                            OwnerNodeRid = RoutingId.From("node-a"),
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                );

        var aLeasePaused = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseALease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var holdLeaseOnce = 1;
        var leaseGated = BlockingLeaseStore.Create(
            backing,
            ownerB.OwnerId,
            () =>
            {
                if (Interlocked.Exchange(ref holdLeaseOnce, 0) != 1)
                    return null;
                aLeasePaused.TrySetResult();
                return releaseALease.Task;
            }
        );
        var store = GatedAuthorityReadStore.Create(leaseGated);
        var gate = (GatedAuthorityReadStore)(object)store;
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = cacheEnabled ? TimeSpan.FromSeconds(5) : TimeSpan.Zero,
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        var bPaused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdBOnce = 1;
        store.AuthorityObservedAsync = async (authorityKey, storeVersion) =>
        {
            if (
                storeVersion == v1Snapshot.StoreVersion
                && Interlocked.Exchange(ref holdBOnce, 0) == 1
            )
            {
                bPaused.TrySetResult();
                await releaseB.Task.ConfigureAwait(false);
            }
            await resolvers.ObserveAuthorityAsync(authorityKey, storeVersion).ConfigureAwait(false);
        };

        try
        {
            var lookupB =
                objectKind == "actor"
                    ? resolvers
                        .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                        .AsTask()
                        .ContinueWith(
                            t =>
                                (
                                    HasRow: t.Result.Row is not null,
                                    t.Result.Kind,
                                    Node: t.Result.Row?.OwnerNodeRid.ToString()
                                ),
                            TaskScheduler.Default
                        )
                    : resolvers
                        .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                        .AsTask()
                        .ContinueWith(
                            t =>
                                (
                                    HasRow: t.Result.Row is not null,
                                    t.Result.Kind,
                                    Node: t.Result.Row?.OwnerNodeRid.ToString()
                                ),
                            TaskScheduler.Default
                        );
            await bPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var savedObserved = store.AuthorityObservedAsync;
            store.AuthorityObservedAsync = null;
            var v2Snapshot =
                objectKind == "actor"
                    ? Assert.IsType<ZLinkAuthoritySnapshot>(
                        await AuthorityLocationTestFixture.PublishActorAsync(
                            backing,
                            InMemoryLocationStoreTests.Actor("owner-a") with
                            {
                                ActorId = id,
                                OwnerId = ownerB.OwnerId,
                                OwnerNodeRid = RoutingId.From("node-b"),
                                LeaseGeneration = ownerB.LeaseGeneration,
                            },
                            replace: true
                        )
                    )
                    : Assert.IsType<ZLinkAuthoritySnapshot>(
                        await AuthorityLocationTestFixture.PublishSpotAsync(
                            backing,
                            InMemoryLocationStoreTests.Spot("owner-a", id) with
                            {
                                OwnerId = ownerB.OwnerId,
                                OwnerNodeRid = RoutingId.From("node-b"),
                                LeaseGeneration = ownerB.LeaseGeneration,
                            },
                            replace: true
                        )
                    );
            Assert.NotEqual(v1Snapshot.StoreVersion, v2Snapshot.StoreVersion);
            store.AuthorityObservedAsync = savedObserved;
            if (objectKind == "spot" && cacheEnabled)
                await resolvers.ObserveAuthorityAsync(
                    ZLinkAuthorityKeyCodec.EncodeSpot(id),
                    v2Snapshot.StoreVersion
                );

            // A reads and notifies v2, then waits on ownerB lease check before caching.
            var lookupA =
                objectKind == "actor"
                    ? resolvers
                        .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                        .AsTask()
                        .ContinueWith(
                            t =>
                                (
                                    HasRow: t.Result.Row is not null,
                                    t.Result.Kind,
                                    Node: t.Result.Row?.OwnerNodeRid.ToString()
                                ),
                            TaskScheduler.Default
                        )
                    : resolvers
                        .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                        .AsTask()
                        .ContinueWith(
                            t =>
                                (
                                    HasRow: t.Result.Row is not null,
                                    t.Result.Kind,
                                    Node: t.Result.Row?.OwnerNodeRid.ToString()
                                ),
                            TaskScheduler.Default
                        );
            await aLeasePaused.Task.WaitAsync(TimeSpan.FromSeconds(5));
            if (objectKind == "actor")
                Assert.False(resolvers.HasCachedActorRoute(new ZLinkActorLocationKey(id)));

            // Release B's delayed v1 notification first while A is still pending lease check.
            releaseB.TrySetResult();
            var b = await lookupB.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(b.HasRow);
            Assert.Equal(ZLinkLocationResolutionKind.Ready, b.Kind);
            Assert.Equal("node-a", b.Node);

            var readsBeforeReleaseA = gate.ReadCount;
            releaseALease.TrySetResult(
                new ZLinkOwnerLeaseReadResult.Found(
                    ownerB,
                    time.GetUtcNow() + LeaseTtl,
                    time.GetUtcNow()
                )
            );
            var a = await lookupA.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(a.HasRow);
            Assert.Equal(ZLinkLocationResolutionKind.Ready, a.Kind);
            Assert.Equal("node-b", a.Node);

            if (objectKind == "actor")
            {
                var actorKey = new ZLinkActorLocationKey(id);
                Assert.False(resolvers.HasCachedActorRoute(actorKey));
                var followUp = await resolvers
                    .ResolveActorRowWithStatusAsync(actorKey)
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(
                    (ZLinkLocationResolutionKind.Ready, "node-b"),
                    (followUp.Kind, followUp.Row?.OwnerNodeRid.ToString())
                );
            }
            else
            {
                var followUp = await resolvers
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(
                    (ZLinkLocationResolutionKind.Ready, "node-b"),
                    (followUp.Kind, followUp.Row?.OwnerNodeRid.ToString())
                );
            }
            Assert.Equal(1, gate.ReadCount - readsBeforeReleaseA);
        }
        finally
        {
            releaseB.TrySetResult();
            releaseALease.TrySetResult(
                new ZLinkOwnerLeaseReadResult.Found(
                    ownerB,
                    time.GetUtcNow() + LeaseTtl,
                    time.GetUtcNow()
                )
            );
        }
    }

    [Fact]
    public async Task ActorClientSendStartedBeforePeerReadRoutesToMovedOwner()
    {
        var time = new ManualTimeProvider();
        var store = new SpotCloseFaultStore(new ZLinkInMemoryLocationStore(time));
        await using var targetA = await SpotCloseHost.StartAsync(store, timeProvider: time);
        await using var targetB = await SpotCloseHost.StartAsync(store, timeProvider: time);
        var submissions = new ConcurrentQueue<(string Method, RoutingId? Target)>();
        await using var source = await SpotCloseHost.StartAsync(
            store,
            timeProvider: time,
            clientOnly: true,
            configureServices: services =>
                services.Replace(
                    ServiceDescriptor.Singleton<IZLinkBackendAdapterFactory>(provider =>
                        RecordingBackendAdapterFactory.Create(
                            ActivatorUtilities.CreateInstance<ZLinkDotNetBackendAdapterFactory>(
                                provider
                            ),
                            submissions
                        )
                    )
                )
        );
        await source
            .WaitForPeerAsync(targetA, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));
        await source
            .WaitForPeerAsync(targetB, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        var actorId = await targetA.CreateActorAsync();
        var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(authorityKey);
        var resolvers = source.Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
        var repository = source.Runtime.Services.GetRequiredService<IZLinkLocationRepository>();
        var v1 = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(authorityKey)
        );
        var targetARid = targetA.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        var targetBRid = targetB.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        var initialOwnerRid = v1.Snapshot.Allocation.Descriptor.Rid;
        var movedOwnerRid = initialOwnerRid == targetARid ? targetBRid : targetARid;
        var movedNode = Assert.Single(
            await resolvers.ListLiveMeshNodesAsync(SpotCloseHost.MeshName),
            node => node.Rid == movedOwnerRid
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(v1.Snapshot.Payload.Span, out var decodedV1)
        );

        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdNext = 1;
        store.BeforeRead = async readKey =>
        {
            if (readKey == metaKey && Interlocked.Exchange(ref holdNext, 0) == 1)
            {
                held.TrySetResult();
                await release.Task.ConfigureAwait(false);
            }
        };

        try
        {
            var client = new ZLinkActorClient(source.Runtime);
            // B starts first through ZLinkActorClient.ResolveActorRouteAsync and waits on Store read.
            var sendB = client.SendToActor(actorId, "moved-probe").Async().AsTask();
            await held.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // A resolves v1 and caches it.
            var a = await resolvers
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(actorId))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ZLinkLocationResolutionKind.Ready, a.Kind);
            Assert.Equal(initialOwnerRid, a.Row?.OwnerNodeRid);

            // Move the Actor to the other server host without notifying source.
            var savedObserved = repository.AuthorityObservedAsync;
            repository.AuthorityObservedAsync = null;
            var ownerB = new ZLinkLocationOwnerToken(movedNode.OwnerId, movedNode.LeaseGeneration);
            var payloadV2 = ZLinkActorAuthorityPayloadCodec.Encode(
                decodedV1 with
                {
                    OwnerId = ownerB.OwnerId,
                    OwnerLeaseGeneration = checked((ulong)ownerB.LeaseGeneration),
                    NodeRid = movedNode.Rid,
                    NodeGeneration = movedNode.LifecycleGeneration,
                }
            );
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await repository.CompareExchangeAuthorityAsync(
                    authorityKey,
                    v1.Snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        payloadV2,
                        ZLinkAuthorityGenerationTransition.NewOwner,
                        ownerB,
                        v1.Snapshot.Allocation with
                        {
                            Descriptor = new ZLinkMeshNodeDescriptorKey(
                                SpotCloseHost.MeshName,
                                movedNode.Rid
                            ),
                            DescriptorLifecycleGeneration = movedNode.LifecycleGeneration,
                        }
                    )
                )
            );
            repository.AuthorityObservedAsync = savedObserved;

            release.TrySetResult();
            await sendB.WaitAsync(TimeSpan.FromSeconds(5));
            var submission = Assert.Single(submissions);
            Assert.Equal(movedOwnerRid, submission.Target);
            Assert.False(resolvers.HasCachedActorRoute(new ZLinkActorLocationKey(actorId)));
        }
        finally
        {
            release.TrySetResult();
            store.BeforeRead = null;
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SpotCreatingLookupInvalidatedByExternalObservationReturnsNoSnapshot(
        bool observeNextVersion
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var spotId = $"spot-creating-invalidated-{observeNextVersion}";
        var key = new ZLinkSpotLocationKey(spotId);
        var authorityKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var meshRid = RoutingId.From("node-a");
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await backing.UpdateMeshNodeAsync(
                    new ZLinkMeshNodeDescriptor(
                        "mesh",
                        meshRid,
                        1,
                        1,
                        "tcp://127.0.0.1:7451",
                        new Dictionary<string, int>(),
                        "plain",
                        ownerA.OwnerId,
                        ownerA.LeaseGeneration,
                        time.GetUtcNow()
                    )
                    {
                        ObjectRole = ZLinkMeshNodeObjectRole.Server,
                        EntrySpotId = "entry-owner",
                        State = ZLinkFrameworkRuntimeState.Serving,
                        ObjectCapabilities =
                        [
                            new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.InstanceSpot,
                                "inst",
                                ZLinkObjectMaintenancePolicyKind.Disabled,
                                false,
                                0
                            ),
                        ],
                        Capacity = new ZLinkPlacementCapacity(
                            new ZLinkPopulationCapacity(0, 0, 0),
                            new ZLinkPopulationCapacity(0, 0, 0),
                            [
                                new ZLinkSpotTypeCapacity(
                                    ZLinkPlacementObjectKind.InstanceSpot,
                                    "inst",
                                    0,
                                    0,
                                    0
                                ),
                            ]
                        ),
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var creating = new ZLinkInstanceSpotAuthorityPayload(
            ZLinkInstanceSpotAuthorityState.Creating,
            spotId,
            "inst",
            "mesh",
            meshRid,
            1,
            ownerA.OwnerId,
            checked((ulong)ownerA.LeaseGeneration)
        );
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await backing.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.InstanceSpot,
                    authorityKey,
                    "inst",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", meshRid),
                    1,
                    ownerA,
                    ZLinkInstanceSpotAuthorityPayloadCodec.Encode(creating),
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(
                            ZLinkPlacementObjectKind.InstanceSpot,
                            "inst",
                            1
                        )
                    )
                )
            )
        );

        ZLinkStoreLocationResolvers? resolvers = null;
        var observedOnce = 0;
        var store = AuthorityInterceptStore.Create(
            backing,
            async () =>
            {
                if (Interlocked.Exchange(ref observedOnce, 1) == 0 && resolvers is not null)
                    await resolvers
                        .ObserveAuthorityAsync(authorityKey, observeNextVersion ? "v2" : null)
                        .ConfigureAwait(false);
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );

        var result = await resolvers
            .ResolveSpotRowWithStatusAsync(key)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Null(result.Row);
        Assert.Equal(ZLinkLocationResolutionKind.Missing, result.Kind);
        Assert.NotNull(result.Authority);
    }

    [Theory]
    [InlineData("authority-invalidated")]
    [InlineData("spot-route-invalidated")]
    public async Task SpotCreatingLookupInvalidatedByExplicitInvalidationReturnsKnownUnavailable(
        string scenario
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var spotId = $"spot-creating-explicit-invalidate-{scenario}";
        var key = new ZLinkSpotLocationKey(spotId);
        var authorityKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var meshRid = RoutingId.From("node-a");
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await backing.UpdateMeshNodeAsync(
                    new ZLinkMeshNodeDescriptor(
                        "mesh",
                        meshRid,
                        1,
                        1,
                        "tcp://127.0.0.1:7451",
                        new Dictionary<string, int>(),
                        "plain",
                        ownerA.OwnerId,
                        ownerA.LeaseGeneration,
                        time.GetUtcNow()
                    )
                    {
                        ObjectRole = ZLinkMeshNodeObjectRole.Server,
                        EntrySpotId = "entry-owner",
                        State = ZLinkFrameworkRuntimeState.Serving,
                        ObjectCapabilities =
                        [
                            new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.InstanceSpot,
                                "inst",
                                ZLinkObjectMaintenancePolicyKind.Disabled,
                                false,
                                0
                            ),
                        ],
                        Capacity = new ZLinkPlacementCapacity(
                            new ZLinkPopulationCapacity(0, 0, 0),
                            new ZLinkPopulationCapacity(0, 0, 0),
                            [
                                new ZLinkSpotTypeCapacity(
                                    ZLinkPlacementObjectKind.InstanceSpot,
                                    "inst",
                                    0,
                                    0,
                                    0
                                ),
                            ]
                        ),
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var creating = new ZLinkInstanceSpotAuthorityPayload(
            ZLinkInstanceSpotAuthorityState.Creating,
            spotId,
            "inst",
            "mesh",
            meshRid,
            1,
            ownerA.OwnerId,
            checked((ulong)ownerA.LeaseGeneration)
        );
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await backing.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.InstanceSpot,
                    authorityKey,
                    "inst",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", meshRid),
                    1,
                    ownerA,
                    ZLinkInstanceSpotAuthorityPayloadCodec.Encode(creating),
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(
                            ZLinkPlacementObjectKind.InstanceSpot,
                            "inst",
                            1
                        )
                    )
                )
            )
        );

        ZLinkStoreLocationResolvers? resolvers = null;
        var observedOnce = 0;
        var store = AuthorityInterceptStore.Create(
            backing,
            async () =>
            {
                if (Interlocked.Exchange(ref observedOnce, 1) == 0 && resolvers is not null)
                {
                    if (scenario == "authority-invalidated")
                        await resolvers
                            .InvalidateAuthorityAsync(authorityKey)
                            .ConfigureAwait(false);
                    else
                        await resolvers.InvalidateSpotRouteAsync(key).ConfigureAwait(false);
                }
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );

        var result = await resolvers
            .ResolveSpotRowWithStatusAsync(key)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Null(result.Row);
        Assert.Equal(ZLinkLocationResolutionKind.KnownUnavailable, result.Kind);
        Assert.Null(result.Authority);
    }

    [Theory]
    [InlineData("missing-lease")]
    [InlineData("closing")]
    [InlineData("stale-lease-token")]
    [InlineData("ready")]
    public async Task SpotLookupInvalidatedDuringLeaseReadReturnsNoSnapshot(string state)
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var ownerA = await ClaimOwnerAsync(backing, "owner-a");
        var spotId = $"spot-lease-invalidated-{state}";
        var key = new ZLinkSpotLocationKey(spotId);
        var authorityKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var meshRid = RoutingId.From("node-a");
        var spotRow = InMemoryLocationStoreTests.Spot("owner-a", spotId) with
        {
            OwnerNodeRid = meshRid,
            OwnerNodeGeneration = 1,
            LeaseGeneration = ownerA.LeaseGeneration,
        };
        var snapshot = Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishSpotAsync(backing, spotRow, replace: true)
        );
        if (state == "closing")
        {
            var closing = new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Closing,
                spotRow.SpotType,
                spotId,
                ownerA.OwnerId,
                checked((ulong)ownerA.LeaseGeneration),
                spotRow.MeshName,
                spotRow.OwnerNodeRid,
                spotRow.OwnerNodeGeneration
            );
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await backing.CompareExchangeAuthorityAsync(
                    authorityKey,
                    snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        ZLinkUserSpotAuthorityPayloadCodec.Encode(closing),
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    )
                )
            );
        }

        var leaseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = BlockingLeaseStore.Create(
            backing,
            ownerA.OwnerId,
            () =>
            {
                leaseStarted.TrySetResult();
                return releaseLease.Task;
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );

        var lookup = resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await leaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await resolvers.InvalidateAuthorityAsync(authorityKey);

        var leaseResult = state switch
        {
            "missing-lease" => (ZLinkOwnerLeaseReadResult)new ZLinkOwnerLeaseReadResult.Missing(),
            "stale-lease-token" => new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(ownerA.OwnerId, ownerA.LeaseGeneration + 1),
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            ),
            _ => new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            ),
        };
        releaseLease.TrySetResult(leaseResult);

        var result = await lookup.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Null(result.Row);
        Assert.Equal(ZLinkLocationResolutionKind.KnownUnavailable, result.Kind);
        Assert.Null(result.Authority);
    }

    [Fact]
    public async Task InstanceSpotResolutionInvalidatedWhileCreatingDoesNotSelectOldTargetOrSend()
    {
        var time = new ManualTimeProvider();
        var store = new SpotCloseFaultStore(new ZLinkInMemoryLocationStore(time));
        await using var oldTarget = await SpotCloseHost.StartAsync(store, timeProvider: time);
        var submissions = new ConcurrentQueue<(string Method, RoutingId? Target)>();
        await using var source = await SpotCloseHost.StartAsync(
            store,
            timeProvider: time,
            clientOnly: true,
            configureServices: services =>
                services.Replace(
                    ServiceDescriptor.Singleton<IZLinkBackendAdapterFactory>(provider =>
                        RecordingBackendAdapterFactory.Create(
                            ActivatorUtilities.CreateInstance<ZLinkDotNetBackendAdapterFactory>(
                                provider
                            ),
                            submissions
                        )
                    )
                )
        );
        await source
            .WaitForPeerAsync(oldTarget, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));
        const string spotId = "spot-creating-runtime-invalidated";
        var authorityKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(authorityKey);
        var resolvers = source.Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
        var repository = source.Runtime.Services.GetRequiredService<IZLinkLocationRepository>();
        var liveNode = Assert.Single(
            await resolvers.ListLiveMeshNodesAsync(SpotCloseHost.MeshName),
            static node => node.ObjectRole == ZLinkMeshNodeObjectRole.Server
        );
        var owner = new ZLinkLocationOwnerToken(liveNode.OwnerId, liveNode.LeaseGeneration);
        var creating = new ZLinkInstanceSpotAuthorityPayload(
            ZLinkInstanceSpotAuthorityState.Creating,
            spotId,
            SpotCloseHost.InstanceType,
            SpotCloseHost.MeshName,
            liveNode.Rid,
            liveNode.LifecycleGeneration,
            owner.OwnerId,
            checked((ulong)owner.LeaseGeneration)
        );
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.InstanceSpot,
                    authorityKey,
                    SpotCloseHost.InstanceType,
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey(SpotCloseHost.MeshName, liveNode.Rid),
                    liveNode.LifecycleGeneration,
                    owner,
                    ZLinkInstanceSpotAuthorityPayloadCodec.Encode(creating),
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(
                            ZLinkPlacementObjectKind.InstanceSpot,
                            SpotCloseHost.InstanceType,
                            1
                        )
                    )
                )
            )
        );

        var injected = 0;
        store.BeforeRead = async readKey =>
        {
            if (readKey == metaKey && Interlocked.Exchange(ref injected, 1) == 0)
                await resolvers.InvalidateAuthorityAsync(authorityKey).ConfigureAwait(false);
        };

        var deadline = time.GetElapsedTime(0) + TimeSpan.FromSeconds(5);
        var wrongType = new InstanceSpotIntentAddress(
            SpotCloseHost.MeshName,
            "other-instance-type",
            spotId
        );
        var typeError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            source
                .Runtime.ResolveInstanceSpotAsync(wrongType, CancellationToken.None, deadline)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, typeError.Kind);

        Volatile.Write(ref injected, 0);
        var sendError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            source.RequestInstanceAsync(spotId).WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, sendError.Kind);
        Assert.Empty(submissions);
        var oldTargetSnapshot = Assert.Single(
            oldTarget
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .GetInstanceSpotMonitoringSnapshots(),
            static item => item.InstanceSpotType == SpotCloseHost.InstanceType
        );
        Assert.Null(oldTargetSnapshot.LastActivationOutcome);
        Assert.Equal(0UL, oldTargetSnapshot.PendingMessageCount);
        Assert.Equal(0, oldTarget.State.HandlerCalls);

        store.BeforeRead = null;
        var validWrongType = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            source
                .Runtime.ResolveInstanceSpotAsync(wrongType, CancellationToken.None, deadline)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.TypeMismatch, validWrongType.Kind);
    }

    [Theory]
    [InlineData("spot")]
    [InlineData("actor")]
    public async Task LookupHeldOnLeaseInvalidatedByDataLostIsolationReturnsKnownUnavailableAndDeleteIsMissing(
        string objectKind
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(backing, time);
        var ownerA = await ClaimOwnerAsync(repository, "owner-a");
        var id = $"{objectKind}-datalost-isolation-lease";
        var authorityKey =
            objectKind == "spot"
                ? ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(id)
                : ZLinkActorAuthorityPayloadCodec.AuthorityKey(id);
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(authorityKey);
        var markerKey = new ZLinkStoreKey($"authority-isolation\0{objectKind}\0{id}");
        var meshRid = RoutingId.From("node-a");
        _ = Assert.IsType<ZLinkAuthoritySnapshot>(
            objectKind == "spot"
                ? await AuthorityLocationTestFixture.PublishSpotAsync(
                    repository,
                    InMemoryLocationStoreTests.Spot("owner-a", id) with
                    {
                        OwnerNodeRid = meshRid,
                        OwnerNodeGeneration = 1,
                        LeaseGeneration = ownerA.LeaseGeneration,
                    },
                    replace: true
                )
                : await AuthorityLocationTestFixture.PublishActorAsync(
                    repository,
                    InMemoryLocationStoreTests.Actor("owner-a") with
                    {
                        ActorId = id,
                        OwnerNodeRid = meshRid,
                        OwnerNodeGeneration = 1,
                        LeaseGeneration = ownerA.LeaseGeneration,
                    },
                    replace: true
                )
        );

        var leaseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = BlockingLeaseStore.Create(
            repository,
            ownerA.OwnerId,
            () =>
            {
                leaseStarted.TrySetResult();
                return releaseLease.Task;
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );
        repository.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;
        repository.AuthorityInvalidatedAsync = resolvers.InvalidateAuthorityAsync;

        var lookup =
            objectKind == "spot"
                ? resolvers
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t => (HasRow: t.Result.Row is not null, t.Result.Kind, t.Result.Authority),
                        TaskScheduler.Default
                    )
                : resolvers
                    .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Authority: (ZLinkAuthoritySnapshot?)null
                            ),
                        TaskScheduler.Default
                    );
        await leaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var currentRaw = Assert.IsType<ZLinkStoreReadResult.Found>(
            await backing.ReadAsync(metaKey)
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await backing.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(metaKey, currentRaw.Value.Version)],
                    [new ZLinkStoreMutation.Put(metaKey, "{not-json"u8.ToArray(), null)]
                )
            )
        );
        var isolationError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadAuthorityAsync(authorityKey).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, isolationError.Kind);
        Assert.IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(markerKey));
        Assert.IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(metaKey));

        releaseLease.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );

        var result = await lookup.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(result.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.KnownUnavailable, result.Kind);
        Assert.Null(result.Authority);
        if (objectKind == "spot")
        {
            var followUp = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                resolvers
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, followUp.Kind);
        }
        else
            Assert.False(resolvers.HasCachedActorRoute(new ZLinkActorLocationKey(id)));

        // Normal deletion of a non-isolated authority record still resolves as Missing.
        var deleteId = $"{objectKind}-normal-delete-lease";
        var deleteAuthorityKey =
            objectKind == "spot"
                ? ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(deleteId)
                : ZLinkActorAuthorityPayloadCodec.AuthorityKey(deleteId);
        var deleteSnapshot = Assert.IsType<ZLinkAuthoritySnapshot>(
            objectKind == "spot"
                ? await AuthorityLocationTestFixture.PublishSpotAsync(
                    repository,
                    InMemoryLocationStoreTests.Spot("owner-a", deleteId) with
                    {
                        OwnerNodeRid = meshRid,
                        OwnerNodeGeneration = 1,
                        LeaseGeneration = ownerA.LeaseGeneration,
                    },
                    replace: true
                )
                : await AuthorityLocationTestFixture.PublishActorAsync(
                    repository,
                    InMemoryLocationStoreTests.Actor("owner-a") with
                    {
                        ActorId = deleteId,
                        OwnerNodeRid = meshRid,
                        OwnerNodeGeneration = 1,
                        LeaseGeneration = ownerA.LeaseGeneration,
                    },
                    replace: true
                )
        );
        var deleteLeaseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDeleteLease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var deleteStore = BlockingLeaseStore.Create(
            repository,
            ownerA.OwnerId,
            () =>
            {
                deleteLeaseStarted.TrySetResult();
                return releaseDeleteLease.Task;
            }
        );
        var deleteLeases = new ZLinkOwnerLeaseTracker(deleteStore, options, time);
        deleteLeases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var deleteResolvers = new ZLinkStoreLocationResolvers(
            deleteStore,
            deleteLeases,
            options: options,
            timeProvider: time
        );
        repository.AuthorityObservedAsync = deleteResolvers.ObserveAuthorityAsync;
        repository.AuthorityInvalidatedAsync = deleteResolvers.InvalidateAuthorityAsync;

        var deleteLookup =
            objectKind == "spot"
                ? deleteResolvers
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(deleteId))
                    .AsTask()
                    .ContinueWith(
                        t => (HasRow: t.Result.Row is not null, t.Result.Kind, t.Result.Authority),
                        TaskScheduler.Default
                    )
                : deleteResolvers
                    .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(deleteId))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Authority: (ZLinkAuthoritySnapshot?)null
                            ),
                        TaskScheduler.Default
                    );
        await deleteLeaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await repository.CompareExchangeAuthorityAsync(
                deleteAuthorityKey,
                deleteSnapshot.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        releaseDeleteLease.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );

        var deleteResult = await deleteLookup.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(deleteResult.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, deleteResult.Kind);

        if (objectKind == "spot")
        {
            var followUp = await deleteResolvers
                .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(deleteId))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Null(followUp.Row);
            Assert.Equal(ZLinkLocationResolutionKind.Missing, followUp.Kind);
            Assert.Null(followUp.Authority);
        }
        else
        {
            var deleteKey = new ZLinkActorLocationKey(deleteId);
            Assert.False(deleteResolvers.HasCachedActorRoute(deleteKey));
            var followUp = await deleteResolvers
                .ResolveActorRowWithStatusAsync(deleteKey)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Null(followUp.Row);
            Assert.Equal(ZLinkLocationResolutionKind.Missing, followUp.Kind);
        }
    }

    [Theory]
    [InlineData("spot")]
    [InlineData("actor")]
    public async Task LookupHeldOnLeaseInvalidatedByPeerCreatedIsolationMarkerReturnsKnownUnavailable(
        string objectKind
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationStore(time);
        var repositoryA = new ZLinkProviderLocationRepository(backing, time);
        var repositoryB = new ZLinkProviderLocationRepository(backing, time);
        var ownerA = await ClaimOwnerAsync(repositoryA, "owner-a");
        var id = $"{objectKind}-peer-datalost-isolation-lease";
        var authorityKey =
            objectKind == "spot"
                ? ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(id)
                : ZLinkActorAuthorityPayloadCodec.AuthorityKey(id);
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(authorityKey);
        var markerKey = new ZLinkStoreKey($"authority-isolation\0{objectKind}\0{id}");
        var meshRid = RoutingId.From("node-a");
        _ = Assert.IsType<ZLinkAuthoritySnapshot>(
            objectKind == "spot"
                ? await AuthorityLocationTestFixture.PublishSpotAsync(
                    repositoryA,
                    InMemoryLocationStoreTests.Spot("owner-a", id) with
                    {
                        OwnerNodeRid = meshRid,
                        OwnerNodeGeneration = 1,
                        LeaseGeneration = ownerA.LeaseGeneration,
                    },
                    replace: true
                )
                : await AuthorityLocationTestFixture.PublishActorAsync(
                    repositoryA,
                    InMemoryLocationStoreTests.Actor("owner-a") with
                    {
                        ActorId = id,
                        OwnerNodeRid = meshRid,
                        OwnerNodeGeneration = 1,
                        LeaseGeneration = ownerA.LeaseGeneration,
                    },
                    replace: true
                )
        );

        var leaseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLease = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var storeA = BlockingLeaseStore.Create(
            repositoryA,
            ownerA.OwnerId,
            () =>
            {
                leaseStarted.TrySetResult();
                return releaseLease.Task;
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leasesA = new ZLinkOwnerLeaseTracker(storeA, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leasesA.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolversA = new ZLinkStoreLocationResolvers(
            storeA,
            leasesA,
            options: options,
            timeProvider: time
        );
        repositoryA.AuthorityObservedAsync = resolversA.ObserveAuthorityAsync;
        repositoryA.AuthorityInvalidatedAsync = resolversA.InvalidateAuthorityAsync;

        var lookup =
            objectKind == "spot"
                ? resolversA
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t => (HasRow: t.Result.Row is not null, t.Result.Kind, t.Result.Authority),
                        TaskScheduler.Default
                    )
                : resolversA
                    .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                    .AsTask()
                    .ContinueWith(
                        t =>
                            (
                                HasRow: t.Result.Row is not null,
                                t.Result.Kind,
                                Authority: (ZLinkAuthoritySnapshot?)null
                            ),
                        TaskScheduler.Default
                    );
        await leaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var currentRaw = Assert.IsType<ZLinkStoreReadResult.Found>(
            await backing.ReadAsync(metaKey)
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await backing.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(metaKey, currentRaw.Value.Version)],
                    [new ZLinkStoreMutation.Put(metaKey, "{not-json"u8.ToArray(), null)]
                )
            )
        );
        var peerIsolationError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repositoryB.ReadAuthorityAsync(authorityKey).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, peerIsolationError.Kind);
        Assert.IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(markerKey));
        Assert.IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(metaKey));

        var observedIsolationError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repositoryA.ReadAuthorityAsync(authorityKey).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, observedIsolationError.Kind);

        releaseLease.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );

        var result = await lookup.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(result.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.KnownUnavailable, result.Kind);
        Assert.Null(result.Authority);
        if (objectKind == "spot")
        {
            var followUp = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                resolversA
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, followUp.Kind);
        }
        else
            Assert.False(resolversA.HasCachedActorRoute(new ZLinkActorLocationKey(id)));
    }

    [Theory]
    [InlineData("spot", "actor", false)]
    [InlineData("spot", "actor", true)]
    [InlineData("spot", "spot", false)]
    [InlineData("actor", "actor", false)]
    public async Task AggregateIsolationInvalidatesAllParticipantsHeldOnLeaseReturnsKnownUnavailable(
        string kindA,
        string kindB,
        bool reverseOrder
    )
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationStore(time);
        Func<ValueTask?>? beforeIsolationRevisionRead = null;
        var repositoryA = new ZLinkProviderLocationRepository(
            ReadInterceptingStore.Create(
                backing,
                new ZLinkStoreKey("authority-isolation-revision"),
                () => beforeIsolationRevisionRead?.Invoke()
            ),
            time
        );
        var repositoryB = new ZLinkProviderLocationRepository(backing, time);
        var ownerA = await ClaimOwnerAsync(repositoryA, "owner-a");
        var meshRid = RoutingId.From("node-a");
        var descriptor = new ZLinkMeshNodeDescriptor(
            "play",
            meshRid,
            1,
            1,
            "tcp://127.0.0.1:7310",
            new Dictionary<string, int>(),
            "plain",
            ownerA.OwnerId,
            ownerA.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "entry-a",
            State = ZLinkFrameworkRuntimeState.Serving,
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.UserSpot,
                    "game",
                    ZLinkObjectMaintenancePolicyKind.Recreate,
                    false,
                    0,
                    false
                ),
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.Actor,
                    "player",
                    ZLinkObjectMaintenancePolicyKind.Recreate,
                    false,
                    0,
                    true
                ),
            ],
            Capacity = new ZLinkPlacementCapacity(
                new ZLinkPopulationCapacity(0, 0, 0),
                new ZLinkPopulationCapacity(0, 0, 0),
                [new ZLinkSpotTypeCapacity(ZLinkPlacementObjectKind.UserSpot, "game", 0, 0, 0)]
            ),
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repositoryA.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );

        async Task<(
            string Kind,
            string Id,
            ZLinkAuthorityKey AuthorityKey,
            ZLinkStoreKey MetaKey,
            ZLinkStoreKey MarkerKey,
            ZLinkAuthoritySnapshot Snapshot
        )> PublishAsync(string kind, string suffix)
        {
            var id = $"{kind}-agg-iso-{suffix}";
            var authorityKey =
                kind == "spot"
                    ? ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(id)
                    : ZLinkActorAuthorityPayloadCodec.AuthorityKey(id);
            var snapshot = Assert.IsType<ZLinkAuthoritySnapshot>(
                kind == "spot"
                    ? await AuthorityLocationTestFixture.PublishSpotAsync(
                        repositoryA,
                        InMemoryLocationStoreTests.Spot("owner-a", id) with
                        {
                            OwnerNodeRid = meshRid,
                            OwnerNodeGeneration = 1,
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
                    : await AuthorityLocationTestFixture.PublishActorAsync(
                        repositoryA,
                        InMemoryLocationStoreTests.Actor("owner-a", id) with
                        {
                            OwnerNodeRid = meshRid,
                            OwnerNodeGeneration = 1,
                            LeaseGeneration = ownerA.LeaseGeneration,
                        },
                        replace: true
                    )
            );
            return (
                kind,
                id,
                authorityKey,
                ZLinkProviderLocationRepository.AuthorityMetaKey(authorityKey),
                new ZLinkStoreKey($"authority-isolation\0{kind}\0{id}"),
                snapshot
            );
        }

        var itemA = await PublishAsync(kindA, "a");
        var itemB = await PublishAsync(kindB, "b");

        var failAuthorityReads = false;
        var blockLeases = false;
        var pendingCount = 0;
        var bothLeasesStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLeases = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var blockingStoreA = BlockingLeaseStore.Create(
            repositoryA,
            ownerA.OwnerId,
            () =>
            {
                if (!blockLeases)
                    return null;
                if (Interlocked.Increment(ref pendingCount) >= 2)
                    bothLeasesStarted.TrySetResult();
                return releaseLeases.Task;
            }
        );
        var storeA = OutageProxy.Create(
            blockingStoreA,
            onReadAuthority: () =>
            {
                if (failAuthorityReads)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "store offline",
                        innerException: new IOException("connection closed")
                    );
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leasesA = new ZLinkOwnerLeaseTracker(storeA, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leasesA.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolversA = new ZLinkStoreLocationResolvers(
            storeA,
            leasesA,
            options: options,
            timeProvider: time
        );
        repositoryA.AuthorityObservedAsync = resolversA.ObserveAuthorityAsync;
        repositoryA.AuthorityInvalidatedAsync = resolversA.InvalidateAuthorityAsync;

        async Task<(
            bool HasRow,
            ZLinkLocationResolutionKind Kind,
            ZLinkAuthoritySnapshot? Authority
        )> LookupAsync(string kind, string id)
        {
            if (kind == "spot")
            {
                var spot = await resolversA
                    .ResolveSpotRowWithStatusAsync(new ZLinkSpotLocationKey(id))
                    .ConfigureAwait(false);
                return (spot.Row is not null, spot.Kind, spot.Authority);
            }
            var actor = await resolversA
                .ResolveActorRowWithStatusAsync(new ZLinkActorLocationKey(id))
                .ConfigureAwait(false);
            return (actor.Row is not null, actor.Kind, null);
        }

        // Warm caches for both keys so stale snapshots exist before the aggregate check.
        var warmA = await LookupAsync(itemA.Kind, itemA.Id).WaitAsync(TimeSpan.FromSeconds(5));
        var warmB = await LookupAsync(itemB.Kind, itemB.Id).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(warmA.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, warmA.Kind);
        Assert.True(warmB.HasRow);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, warmB.Kind);

        time.Advance(TimeSpan.FromSeconds(6));
        confirmedStoreTime = time.GetUtcNow();

        blockLeases = true;
        var lookupA = LookupAsync(itemA.Kind, itemA.Id);
        var lookupB = LookupAsync(itemB.Kind, itemB.Id);
        await bothLeasesStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        ZLinkAggregateParticipant ToParticipant(
            (
                string Kind,
                string Id,
                ZLinkAuthorityKey AuthorityKey,
                ZLinkStoreKey MetaKey,
                ZLinkStoreKey MarkerKey,
                ZLinkAuthoritySnapshot Snapshot
            ) item
        ) =>
            new(
                item.AuthorityKey,
                item.Snapshot.StoreVersion,
                ZLinkAuthorityGenerationTransition.Preserve,
                item.Snapshot.Payload,
                ReadOnlyMemory<byte>.Empty
            );

        var actorCount = (itemA.Kind == "actor" ? 1 : 0) + (itemB.Kind == "actor" ? 1 : 0);
        var spotCount = (itemA.Kind == "spot" ? 1 : 0) + (itemB.Kind == "spot" ? 1 : 0);
        var capacity = new ZLinkCapacityVector(
            actorCount,
            spotCount,
            spotCount > 0
                ? new ZLinkSpotTypeCapacityDelta(
                    ZLinkPlacementObjectKind.UserSpot,
                    "game",
                    spotCount
                )
                : null
        );
        var participants = reverseOrder
            ? new[] { ToParticipant(itemB), ToParticipant(itemA) }
            : new[] { ToParticipant(itemA), ToParticipant(itemB) };
        var request = new ZLinkAggregatePrepareRequest(
            Guid.NewGuid(),
            1,
            participants,
            System.Security.Cryptography.SHA256.HashData([0x41, 0x47, 0x47]),
            new ZLinkMeshNodeDescriptorKey(descriptor.MeshName, descriptor.Rid),
            descriptor.LifecycleGeneration,
            capacity,
            ownerA
        );

        var isolationCheckEntered = false;
        beforeIsolationRevisionRead = () =>
        {
            if (isolationCheckEntered)
                return null;
            isolationCheckEntered = true;
            return new ValueTask(IsolateBothAsync());
        };

        async Task IsolateBothAsync()
        {
            foreach (var item in new[] { itemA, itemB })
            {
                var currentRaw = Assert.IsType<ZLinkStoreReadResult.Found>(
                    await backing.ReadAsync(item.MetaKey)
                );
                Assert.IsType<ZLinkStoreWriteResult.Applied>(
                    await backing.WriteAsync(
                        new ZLinkStoreWriteRequest(
                            [
                                new ZLinkStoreCondition.Version(
                                    item.MetaKey,
                                    currentRaw.Value.Version
                                ),
                            ],
                            [
                                new ZLinkStoreMutation.Put(
                                    item.MetaKey,
                                    "{not-json"u8.ToArray(),
                                    null
                                ),
                            ]
                        )
                    )
                );
                var peerError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    repositoryB.ReadAuthorityAsync(item.AuthorityKey).AsTask()
                );
                Assert.Equal(ZLinkFrameworkErrorKind.DataLost, peerError.Kind);
                Assert.IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(item.MarkerKey));
                Assert.IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(item.MetaKey));
            }
        }

        var aggregateError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repositoryA.PrepareAggregateAsync(request).AsTask()
        );
        beforeIsolationRevisionRead = null;
        Assert.True(isolationCheckEntered);
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, aggregateError.Kind);

        releaseLeases.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                ownerA,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );

        foreach (var (item, lookup) in new[] { (itemA, lookupA), (itemB, lookupB) })
        {
            var result = await lookup.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(result.HasRow);
            Assert.Equal(ZLinkLocationResolutionKind.KnownUnavailable, result.Kind);
            Assert.Null(result.Authority);
            if (item.Kind == "actor")
                Assert.False(resolversA.HasCachedActorRoute(new ZLinkActorLocationKey(item.Id)));
        }

        // Neither a fresh nor a stale previous snapshot remains for either participant.
        blockLeases = false;
        failAuthorityReads = true;
        foreach (var item in new[] { itemA, itemB })
        {
            var outageFollowUp = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                LookupAsync(item.Kind, item.Id).WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, outageFollowUp.Kind);
        }

        failAuthorityReads = false;
        foreach (var item in new[] { itemA, itemB })
        {
            var isolatedFollowUp = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                LookupAsync(item.Kind, item.Id).WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, isolatedFollowUp.Kind);
        }
    }

    [Fact]
    public async Task InstanceSpotLookupHeldOnLeaseInvalidatedByDataLostIsolationIsUnavailableWithoutPendingCreationTarget()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationStore(time);
        var faultStore = new SpotCloseFaultStore(backing);
        await using var host = await SpotCloseHost.StartAsync(
            faultStore,
            timeProvider: time,
            configureLocations: options =>
            {
                options.PollingInterval = TimeSpan.FromSeconds(5);
                options.OwnerLeaseTtl = LeaseTtl;
            }
        );
        var spotId = "spot-creating-datalost-isolation";
        var authorityKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(authorityKey);
        var markerKey = new ZLinkStoreKey($"authority-isolation\0spot\0{spotId}");
        var resolvers = host.Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
        var repository = host.Runtime.Services.GetRequiredService<IZLinkLocationRepository>();
        var liveNode = Assert.Single(
            await resolvers.ListLiveMeshNodesAsync(SpotCloseHost.MeshName),
            static node => node.ObjectRole == ZLinkMeshNodeObjectRole.Server
        );
        var owner = new ZLinkLocationOwnerToken(liveNode.OwnerId, liveNode.LeaseGeneration);
        var creating = new ZLinkInstanceSpotAuthorityPayload(
            ZLinkInstanceSpotAuthorityState.Creating,
            spotId,
            SpotCloseHost.InstanceType,
            SpotCloseHost.MeshName,
            liveNode.Rid,
            liveNode.LifecycleGeneration,
            owner.OwnerId,
            checked((ulong)owner.LeaseGeneration)
        );
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.InstanceSpot,
                    authorityKey,
                    SpotCloseHost.InstanceType,
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey(SpotCloseHost.MeshName, liveNode.Rid),
                    liveNode.LifecycleGeneration,
                    owner,
                    ZLinkInstanceSpotAuthorityPayloadCodec.Encode(creating),
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(
                            ZLinkPlacementObjectKind.InstanceSpot,
                            SpotCloseHost.InstanceType,
                            1
                        )
                    )
                )
            )
        );
        var ready = new ZLinkInstanceSpotAuthorityPayload(
            ZLinkInstanceSpotAuthorityState.Ready,
            spotId,
            SpotCloseHost.InstanceType,
            SpotCloseHost.MeshName,
            liveNode.Rid,
            liveNode.LifecycleGeneration,
            owner.OwnerId,
            checked((ulong)owner.LeaseGeneration)
        );
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository
                .CommitAsync(
                    reserved.Reservation,
                    ZLinkInstanceSpotAuthorityPayloadCodec.Encode(ready)
                )
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5))
        );

        var ownerKey = ZLinkProviderLocationRepository.OwnerKey(owner.OwnerId);
        var leaseReadEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLeaseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var inResolveCall = new AsyncLocal<bool>();
        var seenMetaRead = 0;
        faultStore.BeforeRead = async readKey =>
        {
            if (readKey == metaKey && inResolveCall.Value)
            {
                Volatile.Write(ref seenMetaRead, 1);
                return;
            }
            if (readKey != ownerKey)
                return;
            if (inResolveCall.Value && Volatile.Read(ref seenMetaRead) == 1)
                leaseReadEntered.TrySetResult();
            await releaseLeaseRead.Task.ConfigureAwait(false);
        };

        try
        {
            // Age existing snapshots only after blocking refreshes for this owner.
            time.Advance(TimeSpan.FromSeconds(6));
            var deadline = time.GetElapsedTime(0) + TimeSpan.FromSeconds(5);
            Task<(InstanceSpotIntentAddress Address, ZLinkResolvedSpotHandle? Handle)> resolveTask;
            inResolveCall.Value = true;
            try
            {
                resolveTask = host
                    .Runtime.ResolveInstanceSpotAsync(
                        new InstanceSpotIntentAddress(
                            SpotCloseHost.MeshName,
                            SpotCloseHost.InstanceType,
                            spotId
                        ),
                        CancellationToken.None,
                        deadline
                    )
                    .AsTask();
            }
            finally
            {
                inResolveCall.Value = false;
            }
            await leaseReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(
                resolveTask.IsCompleted,
                $"resolveTask completed early: status={resolveTask.Status}, error={resolveTask.Exception}"
            );

            var currentRaw = Assert.IsType<ZLinkStoreReadResult.Found>(
                await backing.ReadAsync(metaKey)
            );
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await backing.WriteAsync(
                    new ZLinkStoreWriteRequest(
                        [new ZLinkStoreCondition.Version(metaKey, currentRaw.Value.Version)],
                        [new ZLinkStoreMutation.Put(metaKey, "{not-json"u8.ToArray(), null)]
                    )
                )
            );
            var isolationError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                repository
                    .ReadAuthorityAsync(authorityKey)
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, isolationError.Kind);
            Assert.IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(markerKey));
            Assert.IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(metaKey));

            releaseLeaseRead.TrySetResult();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                resolveTask.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.Equal(0, host.State.HandlerCalls);
        }
        finally
        {
            releaseLeaseRead.TrySetResult();
            faultStore.BeforeRead = null;
        }
    }

    [Fact]
    public async Task LeaseTrackerInterleavedFoundAndMissingNeverDiverge()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var token1 = new ZLinkLocationOwnerToken("owner-a", 1);
        var token2 = new ZLinkLocationOwnerToken("owner-a", 2);
        var firstStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseFirst = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseSecond = new TaskCompletionSource<ZLinkOwnerLeaseReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var call = 0;
        var store = BlockingLeaseStore.Create(
            backing,
            "owner-a",
            () =>
            {
                var next = Interlocked.Increment(ref call);
                if (next == 1)
                {
                    firstStarted.TrySetResult();
                    return releaseFirst.Task;
                }
                if (next == 2)
                {
                    secondStarted.TrySetResult();
                    return releaseSecond.Task;
                }
                throw new InvalidOperationException($"Unexpected call {next}");
            }
        );
        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);

        // Case 1: older Found applies first, then newer Missing clears both cache and token check.
        var olderFound = leases.ReadLiveSnapshotAsync("owner-a", CancellationToken.None).AsTask();
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var newerMissing = leases.ReadLiveSnapshotAsync("owner-a", CancellationToken.None).AsTask();
        await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        releaseFirst.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                token1,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        Assert.Equal(token1, (await olderFound.WaitAsync(TimeSpan.FromSeconds(5)))?.Token);
        Assert.True(leases.IsObservedTokenUnexpired(token1));

        releaseSecond.TrySetResult(new ZLinkOwnerLeaseReadResult.Missing());
        Assert.Null(await newerMissing.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(leases.IsObservedTokenUnexpired(token1));

        // Case 2: newer Missing applies first, then older Found finishes; token1 must stay rejected.
        call = 0;
        firstStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        releaseFirst = new(TaskCreationOptions.RunContinuationsAsynchronously);
        secondStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        releaseSecond = new(TaskCreationOptions.RunContinuationsAsynchronously);

        olderFound = leases.ReadLiveSnapshotAsync("owner-a", CancellationToken.None).AsTask();
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        newerMissing = leases.ReadLiveSnapshotAsync("owner-a", CancellationToken.None).AsTask();
        await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        releaseSecond.TrySetResult(new ZLinkOwnerLeaseReadResult.Missing());
        Assert.Null(await newerMissing.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(leases.IsObservedTokenUnexpired(token1));

        releaseFirst.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                token1,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        Assert.Null(await olderFound.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(leases.IsObservedTokenUnexpired(token1));

        // Case 3: newer Found(token2) applies first, then older Missing finishes; token2 stays live.
        call = 0;
        firstStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        releaseFirst = new(TaskCreationOptions.RunContinuationsAsynchronously);
        secondStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        releaseSecond = new(TaskCreationOptions.RunContinuationsAsynchronously);

        var olderMissing = leases.ReadLiveSnapshotAsync("owner-a", CancellationToken.None).AsTask();
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var newerFound = leases.ReadLiveSnapshotAsync("owner-a", CancellationToken.None).AsTask();
        await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        releaseSecond.TrySetResult(
            new ZLinkOwnerLeaseReadResult.Found(
                token2,
                time.GetUtcNow() + LeaseTtl,
                time.GetUtcNow()
            )
        );
        Assert.Equal(token2, (await newerFound.WaitAsync(TimeSpan.FromSeconds(5)))?.Token);
        Assert.True(leases.IsObservedTokenUnexpired(token2));

        releaseFirst.TrySetResult(new ZLinkOwnerLeaseReadResult.Missing());
        Assert.Equal(token2, (await olderMissing.WaitAsync(TimeSpan.FromSeconds(5)))?.Token);
        Assert.True(leases.IsObservedTokenUnexpired(token2));
        Assert.False(leases.IsObservedTokenUnexpired(token1));
    }

    [Fact]
    public async Task AgedActorRouteFallsBackOnLeaseCommunicationFailureWhenVersionUnchanged()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        await backing.ClaimLiveOwnerAsync("owner-a", LeaseTtl);
        var row = InMemoryLocationStoreTests.Actor("owner-a") with
        {
            ActorId = "actor-aged-same-version",
            OwnerNodeRid = RoutingId.From("node-a"),
        };
        var key = new ZLinkActorLocationKey(row.ActorId);
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, row, replace: true)
        );

        var authorityReads = 0;
        var failLease = false;
        var store = OutageProxy.Create(
            backing,
            onReadAuthority: () => Interlocked.Increment(ref authorityReads),
            onReadLease: () =>
            {
                if (failLease)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "lease store offline",
                        innerException: new IOException("connection reset")
                    );
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );

        var initial = await resolvers.ResolveActorRowAsync(key);
        Assert.NotNull(initial);
        Assert.Equal(1, authorityReads);

        // Age past RouteCacheMaxAge with confirmed Store time still before lease expiry.
        time.Advance(TimeSpan.FromSeconds(3));
        failLease = true;

        var fallback = await resolvers.ResolveActorRowAsync(key);
        Assert.Same(initial, fallback);
        Assert.Equal(2, authorityReads);

        // Retry throttling applies during OwnerLeaseRenewInterval.
        var throttled = await resolvers.ResolveActorRowAsync(key);
        Assert.Same(initial, throttled);
        Assert.Equal(2, authorityReads);
    }

    [Fact]
    public async Task AgedActorRouteInvalidatedBeforeLeaseFailureWhenVersionChanges()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        await backing.ClaimLiveOwnerAsync("owner-a", LeaseTtl);
        var row1 = InMemoryLocationStoreTests.Actor("owner-a") with
        {
            ActorId = "actor-aged-new-version",
            OwnerNodeRid = RoutingId.From("node-a"),
        };
        var key = new ZLinkActorLocationKey(row1.ActorId);
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, row1, replace: true)
        );

        var failLease = false;
        var store = OutageProxy.Create(
            backing,
            onReadAuthority: () => { },
            onReadLease: () =>
            {
                if (failLease)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "lease store offline",
                        innerException: new IOException("connection reset")
                    );
            }
        );
        var options = new ZLinkLocationOptions
        {
            RouteCacheMaxAge = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseTtl = LeaseTtl,
        };
        var leases = new ZLinkOwnerLeaseTracker(store, options, time);
        var confirmedStoreTime = time.GetUtcNow();
        leases.BindStoreTimeObserver(expiresAt => confirmedStoreTime >= expiresAt);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            leases,
            options: options,
            timeProvider: time
        );

        Assert.NotNull(await resolvers.ResolveActorRowAsync(key));
        Assert.True(resolvers.HasCachedActorRoute(key));

        // Update authority to a new StoreVersion before lease read starts failing.
        var row2 = row1 with
        {
            OwnerNodeRid = RoutingId.From("node-b"),
        };
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(backing, row2, replace: true)
        );

        time.Advance(TimeSpan.FromSeconds(3));
        failLease = true;

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            resolvers.ResolveActorRowAsync(key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.False(resolvers.HasCachedActorRoute(key));
    }

    [Fact]
    public async Task SharedPeerReadFault_ObservesExceptionWhenAllWaitersCancelAndPropagatesToRemaining()
    {
        var allCancelledMessage = $"shared-all-cancelled-fault-{Guid.NewGuid():N}";
        var partialFaultMessage = $"shared-partial-cancel-fault-{Guid.NewGuid():N}";
        var unobserved = new List<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
        {
            lock (unobserved)
                unobserved.Add(e.Exception);
            e.SetObserved();
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            // Case 1: all waiters cancel before the shared read faults; confirm completion and GC
            // of the peer owner state, source task, and fault object before checking the event.
            var refs = await RunAllWaitersCancelledBeforeFaultAsync(allCancelledMessage);
            for (var attempt = 0; attempt < 100; attempt++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                if (!refs.PeerValues.IsAlive && !refs.ReleaseTask.IsAlive && !refs.Fault.IsAlive)
                    break;
                await Task.Delay(10);
            }
            Assert.False(refs.PeerValues.IsAlive);
            Assert.False(refs.ReleaseTask.IsAlive);
            Assert.False(refs.Fault.IsAlive);

            lock (unobserved)
                Assert.DoesNotContain(
                    unobserved,
                    err =>
                        err is AggregateException agg
                        && agg.InnerExceptions.Any(inner =>
                            string.Equals(
                                inner.Message,
                                allCancelledMessage,
                                StringComparison.Ordinal
                            )
                        )
                );

            // Case 2: one of two waiters cancels; remaining waiter receives the original fault.
            await RunPartialCancelPropagatesFaultAsync(partialFaultMessage);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<(
        WeakReference PeerValues,
        WeakReference ReleaseTask,
        WeakReference Fault
    )> RunAllWaitersCancelledBeforeFaultAsync(string faultMessage)
    {
        var peerValues = new ZLinkPeerOwnerValues();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // Default options allow synchronous continuation into FindAndVerifyAsync's catch/FinishValidation.
        var release = new TaskCompletionSource<IReadOnlyList<ZLinkMeshNodeDescriptor>>();
        using var cts1 = new CancellationTokenSource();
        using var cts2 = new CancellationTokenSource();
        var w1 = peerValues
            .ResolveAsync(
                "mesh",
                RoutingId.From("cancel-all-peer"),
                1,
                (_, _) =>
                {
                    started.TrySetResult();
                    return new ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>>(release.Task);
                },
                (_, _) =>
                    ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                        new ZLinkOwnerLeaseReadResult.Missing()
                    ),
                cts1.Token
            )
            .AsTask();
        var w2 = peerValues
            .ResolveAsync(
                "mesh",
                RoutingId.From("cancel-all-peer"),
                1,
                (_, _) => throw new InvalidOperationException("must share read"),
                (_, _) =>
                    ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                        new ZLinkOwnerLeaseReadResult.Missing()
                    ),
                cts2.Token
            )
            .AsTask();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cts1.Cancel();
        cts2.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => w1);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => w2);
        var fault = new InvalidOperationException(faultMessage);
        Assert.True(release.TrySetException(fault));
        Assert.True(release.Task.IsFaulted);
        return (
            new WeakReference(peerValues),
            new WeakReference(release.Task),
            new WeakReference(fault)
        );
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task RunPartialCancelPropagatesFaultAsync(string faultMessage)
    {
        var peerValues = new ZLinkPeerOwnerValues();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<IReadOnlyList<ZLinkMeshNodeDescriptor>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var partialCts = new CancellationTokenSource();
        var cancelled = peerValues
            .ResolveAsync(
                "mesh",
                RoutingId.From("cancel-one-peer"),
                2,
                (_, _) =>
                {
                    started.TrySetResult();
                    return new ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>>(release.Task);
                },
                (_, _) =>
                    ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                        new ZLinkOwnerLeaseReadResult.Missing()
                    ),
                partialCts.Token
            )
            .AsTask();
        var remaining = peerValues
            .ResolveAsync(
                "mesh",
                RoutingId.From("cancel-one-peer"),
                2,
                (_, _) => throw new InvalidOperationException("must share read"),
                (_, _) =>
                    ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                        new ZLinkOwnerLeaseReadResult.Missing()
                    ),
                CancellationToken.None
            )
            .AsTask();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        partialCts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);
        var partialFault = new InvalidOperationException(faultMessage);
        release.TrySetException(partialFault);
        var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => remaining);
        Assert.Same(partialFault, observed);
    }

    [Fact]
    public async Task ReadyInstanceSpotFallbackRefusesStateChangesBeforeHandlerStarts()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationStore(time);
        var outage = new SwitchableProviderStore(backing);
        var sharedStore = new SpotCloseFaultStore(outage);
        await using var server = await SpotCloseHost.StartAsync(
            sharedStore: sharedStore,
            timeProvider: time,
            relocateInstances: true,
            configureLocations: location =>
            {
                location.PollingInterval = TimeSpan.FromSeconds(2);
                location.RouteCacheMaxAge = TimeSpan.FromSeconds(2);
                location.MessageFollowDuration = TimeSpan.FromSeconds(10);
                location.OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5);
                location.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(3);
                location.OwnerLeaseTtl = TimeSpan.FromSeconds(30);
                location.OwnerLeaseFencingMargin = TimeSpan.FromSeconds(5);
            }
        );

        var nodeRuntime = server.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var nodeGen = nodeRuntime.Node.MeshStatus().LifecycleGeneration;
        var payload = ZLinkClientCallCodec
            .EncodeEnvelopeParts(
                ZLinkClientCallCodec.CreateEnvelope(
                    time,
                    ZLinkMessageKind.Request,
                    SpotCloseHost.MeshName,
                    nameof(SpotCloseProbeRequest)
                ),
                new SpotCloseProbeRequest("check-refusal"),
                null
            )
            .Select(static part => (ReadOnlyMemory<byte>)part.ToArray())
            .ToArray();

        async Task<InstanceSpotActivationTerminal> InvokeAsync(
            string spotId,
            string stableType,
            ulong targetNodeGeneration
        ) =>
            await nodeRuntime.ActivateInstanceSpotLocalAsync(
                new InstanceSpotActivationTarget(
                    SpotCloseHost.MeshName,
                    nodeRuntime.Node.RoutingId,
                    targetNodeGeneration,
                    spotId,
                    stableType,
                    "1"
                ),
                nodeRuntime.Node.RoutingId,
                nodeGen,
                new MeshOperationId(99, 1),
                nodeRuntime.EntrySpotId ?? string.Empty,
                payload,
                request: true,
                checked((ulong)time.GetUtcNow().AddSeconds(5).ToUnixTimeMilliseconds()),
                metadata: null,
                CancellationToken.None
            );

        // Wrong stableType and wrong generation are rejected without starting the handler.
        const string guardSpotId = "outage-guard-instance";
        await server.RequestInstanceAsync(guardSpotId, "init").WaitAsync(TimeSpan.FromSeconds(5));
        var beforeCalls = server.State.HandlerCalls;
        outage.FailAll = true;
        var wrongType = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            InvokeAsync(guardSpotId, "other-instance-type", nodeGen)
                .WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, wrongType.Kind);
        var wrongGen = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            InvokeAsync(guardSpotId, SpotCloseHost.InstanceType, nodeGen + 1)
                .WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, wrongGen.Kind);
        Assert.Equal(beforeCalls, server.State.HandlerCalls);

        // Relocation seal refuses admission without starting the handler.
        var guardActivation = Assert.IsType<ZLinkInstanceSpotActivation>(
            nodeRuntime.Spots.Single(spot => spot.SpotId == guardSpotId)
        );
        var seal = await guardActivation
            .TrySealRelocationAsync()
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(seal);
        var relocating = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            InvokeAsync(guardSpotId, SpotCloseHost.InstanceType, nodeGen)
                .WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, relocating.Kind);
        Assert.Equal(beforeCalls, server.State.HandlerCalls);
        Assert.True(
            await guardActivation
                .AbortRelocationAsync(seal!)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5))
        );

        // Execution right loss refuses admission without starting the handler.
        outage.FailAll = false;
        const string fencedSpotId = "outage-fenced-instance";
        await server.RequestInstanceAsync(fencedSpotId, "init").WaitAsync(TimeSpan.FromSeconds(5));
        beforeCalls = server.State.HandlerCalls;
        var fencedActivation = Assert.IsType<ZLinkInstanceSpotActivation>(
            nodeRuntime.Spots.Single(spot => spot.SpotId == fencedSpotId)
        );
        fencedActivation.FenceLocationExecution();
        outage.FailAll = true;
        var fenced = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            InvokeAsync(fencedSpotId, SpotCloseHost.InstanceType, nodeGen)
                .WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, fenced.Kind);
        Assert.Equal(beforeCalls, server.State.HandlerCalls);

        // Closing refuses admission without starting the handler.
        outage.FailAll = false;
        const string closingSpotId = "outage-closing-instance";
        await server.RequestInstanceAsync(closingSpotId, "init").WaitAsync(TimeSpan.FromSeconds(5));
        beforeCalls = server.State.HandlerCalls;
        var closingActivation = Assert.IsType<ZLinkInstanceSpotActivation>(
            nodeRuntime.Spots.Single(spot => spot.SpotId == closingSpotId)
        );
        await closingActivation
            .CloseAsync(
                ZLinkSpotCloseReason.ExplicitClose,
                ZLinkSpotClosingDeadline.After(TimeSpan.FromSeconds(5), time),
                CancellationToken.None
            )
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        outage.FailAll = true;
        var closing = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            InvokeAsync(closingSpotId, SpotCloseHost.InstanceType, nodeGen)
                .WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, closing.Kind);
        Assert.Equal(beforeCalls, server.State.HandlerCalls);
    }

    [Fact]
    public async Task ReadyInstanceSpotFallbackRefusesWhenRelocationSealAcquiredDuringSourceWait()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationStore(time);
        var outage = new SwitchableProviderStore(backing);
        var sharedStore = new SpotCloseFaultStore(outage);
        await using var server = await SpotCloseHost.StartAsync(
            sharedStore: sharedStore,
            timeProvider: time,
            relocateInstances: true,
            configureLocations: location =>
            {
                location.PollingInterval = TimeSpan.FromSeconds(2);
                location.RouteCacheMaxAge = TimeSpan.FromSeconds(2);
                location.MessageFollowDuration = TimeSpan.FromSeconds(10);
                location.OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5);
                location.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(3);
                location.OwnerLeaseTtl = TimeSpan.FromSeconds(30);
                location.OwnerLeaseFencingMargin = TimeSpan.FromSeconds(5);
            }
        );

        const string spotId = "outage-sealed-mid-wait";
        await server.RequestInstanceAsync(spotId, "init").WaitAsync(TimeSpan.FromSeconds(5));
        var beforeCalls = server.State.HandlerCalls;

        var nodeRuntime = server.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var nodeGen = nodeRuntime.Node.MeshStatus().LifecycleGeneration;
        var activation = Assert.IsType<ZLinkInstanceSpotActivation>(
            nodeRuntime.Spots.Single(spot => spot.SpotId == spotId)
        );
        Assert.False(activation.HasAnyBarrier);

        var authorityReadFailed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var readyFallbackWaiting = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var scanStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var leaseReadStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseScan = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        // Register a distinct remote source node and owner lease, gating both descriptor scans and
        // remote owner-lease reads BEFORE publishing the descriptor so background discovery cannot
        // verify and cache the peer owner ahead of the source wait.
        var repository = server.Runtime.Services.GetRequiredService<IZLinkLocationRepository>();
        var remoteOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync("remote-source-owner", LeaseTtl)
            )
            .Token;
        var remoteRid = RoutingId.From("remote-source-node");
        const ulong remoteGen = 7;

        var inTestSetup = new AsyncLocal<bool>();
        ZLinkSpotRelocationSeal? seal = null;
        try
        {
            outage.OnRead = key =>
            {
                if (
                    !inTestSetup.Value
                    && key.Value.Contains("remote-source-owner", StringComparison.Ordinal)
                )
                {
                    leaseReadStarted.TrySetResult();
                    return releaseLease.Task;
                }
                return null;
            };
            outage.OnScan = async (request, ct) =>
            {
                if (
                    !inTestSetup.Value
                    && request.Prefix.Contains("mesh-node", StringComparison.Ordinal)
                )
                {
                    scanStarted.TrySetResult();
                    await releaseScan.Task.WaitAsync(ct).ConfigureAwait(false);
                    return await backing.ScanAsync(request, ct).ConfigureAwait(false);
                }
                return null;
            };

            inTestSetup.Value = true;
            try
            {
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    (
                        await repository.UpdateMeshNodeAsync(
                            new ZLinkMeshNodeDescriptor(
                                SpotCloseHost.MeshName,
                                remoteRid,
                                remoteGen,
                                1,
                                "tcp://127.0.0.1:7450",
                                new Dictionary<string, int>(),
                                "plain",
                                remoteOwner.OwnerId,
                                remoteOwner.LeaseGeneration,
                                time.GetUtcNow()
                            )
                            {
                                ObjectRole = ZLinkMeshNodeObjectRole.Client,
                                State = ZLinkFrameworkRuntimeState.Serving,
                            },
                            ZLinkLocationWriteIntent.NewClaim
                        )
                    ).Status
                );
            }
            finally
            {
                inTestSetup.Value = false;
            }

            nodeRuntime.Catalog.ReadyFallbackWaitingForSource = () =>
                readyFallbackWaiting.TrySetResult();
            outage.FailRead = key =>
            {
                if (key.Value.Contains(spotId, StringComparison.Ordinal))
                {
                    authorityReadFailed.TrySetResult();
                    return true;
                }
                return false;
            };

            var payload = ZLinkClientCallCodec
                .EncodeEnvelopeParts(
                    ZLinkClientCallCodec.CreateEnvelope(
                        time,
                        ZLinkMessageKind.Request,
                        SpotCloseHost.MeshName,
                        nameof(SpotCloseProbeRequest)
                    ),
                    new SpotCloseProbeRequest("mid-wait-seal"),
                    null
                )
                .Select(static part => (ReadOnlyMemory<byte>)part.ToArray())
                .ToArray();

            var invokeTask = nodeRuntime.ActivateInstanceSpotLocalAsync(
                new InstanceSpotActivationTarget(
                    SpotCloseHost.MeshName,
                    nodeRuntime.Node.RoutingId,
                    nodeGen,
                    spotId,
                    SpotCloseHost.InstanceType,
                    "1"
                ),
                remoteRid,
                remoteGen,
                new MeshOperationId(100, 1),
                string.Empty,
                payload,
                request: true,
                checked((ulong)time.GetUtcNow().AddSeconds(10).ToUnixTimeMilliseconds()),
                metadata: null,
                CancellationToken.None
            );

            await authorityReadFailed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await await Task.WhenAny(scanStarted.Task, leaseReadStarted.Task)
                .WaitAsync(TimeSpan.FromSeconds(5));
            await readyFallbackWaiting.Task.WaitAsync(TimeSpan.FromSeconds(5));

            seal = await activation
                .TrySealRelocationAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(seal);
            Assert.True(activation.HasAnyBarrier);

            releaseScan.TrySetResult();
            releaseLease.TrySetResult();

            var refused = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                invokeTask.AsTask().WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, refused.Kind);
            Assert.Equal("store offline", refused.Message);
            Assert.Equal(beforeCalls, server.State.HandlerCalls);
        }
        finally
        {
            nodeRuntime.Catalog.ReadyFallbackWaitingForSource = null;
            outage.FailRead = null;
            outage.OnRead = null;
            outage.OnScan = null;
            releaseScan.TrySetResult();
            releaseLease.TrySetResult();
            if (seal is not null)
                Assert.True(
                    await activation
                        .AbortRelocationAsync(seal)
                        .AsTask()
                        .WaitAsync(TimeSpan.FromSeconds(5))
                );
        }
    }

    private static async ValueTask<ZLinkLocationOwnerToken> ClaimOwnerAsync(
        IZLinkLocationRepository store,
        string ownerId
    )
    {
        var claim = await store.ClaimOwnerLeaseAsync(ownerId, LeaseTtl);
        return Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(claim).Token;
    }

    private class OutageProxy : DispatchProxy
    {
        private IZLinkLocationRepository _inner = null!;
        private Action _onReadAuthority = null!;
        private Action? _onReadLease;

        internal static IZLinkLocationRepository Create(
            IZLinkLocationRepository inner,
            Action onReadAuthority,
            Action? onReadLease = null
        )
        {
            var proxy = Create<IZLinkLocationRepository, OutageProxy>();
            var state = (OutageProxy)(object)proxy;
            state._inner = inner;
            state._onReadAuthority = onReadAuthority;
            state._onReadLease = onReadLease;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name == nameof(IZLinkLocationRepository.ReadTypedAuthorityAsync))
                _onReadAuthority();
            else if (targetMethod?.Name == nameof(IZLinkLocationRepository.ReadOwnerLeaseAsync))
                _onReadLease?.Invoke();
            return targetMethod!.Invoke(_inner, args);
        }
    }

    private class GatedPeerStore : DispatchProxy
    {
        private ZLinkLocationOwnerToken _lease;
        private TimeProvider _time = TimeProvider.System;
        private Func<Task<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>> _readDescriptors = null!;

        internal int DescriptorReads { get; private set; }
        internal int LeaseReads { get; private set; }

        internal static IZLinkLocationRepository Create(
            ZLinkLocationOwnerToken lease,
            TimeProvider time,
            Func<Task<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>> readDescriptors
        )
        {
            var proxy = Create<IZLinkLocationRepository, GatedPeerStore>();
            var state = (GatedPeerStore)(object)proxy;
            state._lease = lease;
            state._time = time;
            state._readDescriptors = readDescriptors;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod?.Name)
            {
                case nameof(IZLinkLocationRepository.ListMeshNodesAsync):
                    DescriptorReads++;
                    return new ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>(
                        _readDescriptors()
                    );
                case nameof(IZLinkLocationRepository.ReadOwnerLeaseAsync):
                    LeaseReads++;
                    return ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                        new ZLinkOwnerLeaseReadResult.Found(
                            _lease,
                            _time.GetUtcNow() + LeaseTtl,
                            _time.GetUtcNow()
                        )
                    );
                default:
                    throw new NotSupportedException(targetMethod?.Name);
            }
        }
    }

    private class AuthorityInterceptStore : DispatchProxy
    {
        private IZLinkLocationRepository _inner = null!;
        private Func<ValueTask> _afterRead = null!;

        internal static IZLinkLocationRepository Create(
            IZLinkLocationRepository inner,
            Func<ValueTask> afterRead
        )
        {
            var proxy = Create<IZLinkLocationRepository, AuthorityInterceptStore>();
            var state = (AuthorityInterceptStore)(object)proxy;
            state._inner = inner;
            state._afterRead = afterRead;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name == nameof(IZLinkLocationRepository.ReadTypedAuthorityAsync))
                return ReadWithInterceptAsync(
                    (ValueTask<ZLinkAuthorityReadResult>)targetMethod.Invoke(_inner, args)!
                );
            return targetMethod!.Invoke(_inner, args);
        }

        private async ValueTask<ZLinkAuthorityReadResult> ReadWithInterceptAsync(
            ValueTask<ZLinkAuthorityReadResult> read
        )
        {
            var result = await read.ConfigureAwait(false);
            await _afterRead().ConfigureAwait(false);
            return result;
        }
    }

    private sealed class RecordingBackendAdapterFactory(
        IZLinkBackendAdapterFactory inner,
        ConcurrentQueue<(string Method, RoutingId? Target)> submissions
    ) : IZLinkBackendAdapterFactory
    {
        internal static IZLinkBackendAdapterFactory Create(
            IZLinkBackendAdapterFactory inner,
            ConcurrentQueue<(string Method, RoutingId? Target)> submissions
        ) => new RecordingBackendAdapterFactory(inner, submissions);

        public IZLinkBackendRuntimeContext CreateRuntimeContext()
        {
            var context = inner.CreateRuntimeContext();
            return RecordingRuntimeContextProxy.Create(context, submissions);
        }

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() =>
            inner.CreateMonitoringAdapter();
    }

    private class RecordingRuntimeContextProxy : DispatchProxy
    {
        private IZLinkBackendRuntimeContext _inner = null!;
        private ConcurrentQueue<(string Method, RoutingId? Target)> _submissions = null!;

        internal static IZLinkBackendRuntimeContext Create(
            IZLinkBackendRuntimeContext inner,
            ConcurrentQueue<(string Method, RoutingId? Target)> submissions
        )
        {
            var proxy = Create<IZLinkBackendRuntimeContext, RecordingRuntimeContextProxy>();
            var state = (RecordingRuntimeContextProxy)(object)proxy;
            state._inner = inner;
            state._submissions = submissions;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            var result = targetMethod!.Invoke(_inner, args);
            if (
                targetMethod.Name == nameof(IZLinkBackendRuntimeContext.CreateSpotNode)
                && result is IZLinkBackendSpotNode spotNode
            )
                return RecordingSpotNodeProxy.Create(spotNode, _submissions);
            return result;
        }
    }

    internal interface IRecordingSpotNode
        : IZLinkBackendSpotNode,
            IZLinkBackendAuthorityObserver,
            IZLinkBackendRequestSourceFenceObserver { }

    private class RecordingSpotNodeProxy : DispatchProxy
    {
        private IZLinkBackendSpotNode _inner = null!;
        private ConcurrentQueue<(string Method, RoutingId? Target)> _submissions = null!;

        internal static IZLinkBackendSpotNode Create(
            IZLinkBackendSpotNode inner,
            ConcurrentQueue<(string Method, RoutingId? Target)> submissions
        )
        {
            var proxy = Create<IRecordingSpotNode, RecordingSpotNodeProxy>();
            var state = (RecordingSpotNodeProxy)(object)proxy;
            state._inner = inner;
            state._submissions = submissions;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name == nameof(IZLinkBackendSpotNode.ActivateInstanceSpotAsync))
                _submissions.Enqueue(
                    (targetMethod.Name, ((InstanceSpotActivationTarget)args![0]!).TargetNodeRid)
                );
            else if (
                targetMethod?.Name
                is nameof(IZLinkBackendSpotNode.SendToActor)
                    or nameof(IZLinkBackendSpotNode.SendToActorAsync)
            )
                _submissions.Enqueue(
                    (targetMethod.Name, ((ZLinkBackendActorRef)args![0]!).NodeRid)
                );
            else if (targetMethod?.Name == nameof(IZLinkBackendSpotNode.SubmitActorPacketAsync))
                _submissions.Enqueue((targetMethod.Name, (RoutingId)args![0]!));
            var result = targetMethod!.Invoke(_inner, args);
            if (result is IZLinkBackendSpot spot)
                return RecordingSpotProxy.Create(spot, _submissions);
            return result;
        }
    }

    private class RecordingSpotProxy : DispatchProxy
    {
        private IZLinkBackendSpot _inner = null!;
        private ConcurrentQueue<(string Method, RoutingId? Target)> _submissions = null!;

        internal static IZLinkBackendSpot Create(
            IZLinkBackendSpot inner,
            ConcurrentQueue<(string Method, RoutingId? Target)> submissions
        )
        {
            var proxy = Create<IZLinkBackendSpot, RecordingSpotProxy>();
            var state = (RecordingSpotProxy)(object)proxy;
            state._inner = inner;
            state._submissions = submissions;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod?.Name)
            {
                case nameof(IZLinkBackendSpot.RequestToSpot):
                case nameof(IZLinkBackendSpot.SendToSpot):
                case nameof(IZLinkBackendSpotMessageFollower.MessageFollowRequestToSpot):
                    _submissions.Enqueue(
                        (
                            targetMethod.Name,
                            args?.FirstOrDefault(static arg => arg is RoutingId) as RoutingId?
                        )
                    );
                    break;
            }
            return targetMethod!.Invoke(_inner, args);
        }
    }

    private class BlockingLeaseStore : DispatchProxy
    {
        private IZLinkLocationRepository _inner = null!;
        private string _ownerId = "";
        private Func<Task<ZLinkOwnerLeaseReadResult>?> _block = null!;

        internal static IZLinkLocationRepository Create(
            IZLinkLocationRepository inner,
            string ownerId,
            Func<Task<ZLinkOwnerLeaseReadResult>?> block
        )
        {
            var proxy = Create<IZLinkLocationRepository, BlockingLeaseStore>();
            var state = (BlockingLeaseStore)(object)proxy;
            state._inner = inner;
            state._ownerId = ownerId;
            state._block = block;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (
                targetMethod?.Name == nameof(IZLinkLocationRepository.ReadOwnerLeaseAsync)
                && (string?)args![0] == _ownerId
                && _block() is { } pending
            )
                return new ValueTask<ZLinkOwnerLeaseReadResult>(pending);
            return targetMethod!.Invoke(_inner, args);
        }
    }

    private class ReadInterceptingStore : DispatchProxy
    {
        private IZLinkLocationStore _inner = null!;
        private ZLinkStoreKey _targetKey;
        private Func<ValueTask?> _beforeRead = null!;

        internal static IZLinkLocationStore Create(
            IZLinkLocationStore inner,
            ZLinkStoreKey targetKey,
            Func<ValueTask?> beforeRead
        )
        {
            var proxy = Create<IZLinkLocationStore, ReadInterceptingStore>();
            var state = (ReadInterceptingStore)(object)proxy;
            state._inner = inner;
            state._targetKey = targetKey;
            state._beforeRead = beforeRead;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (
                targetMethod?.Name == nameof(IZLinkLocationStore.ReadAsync)
                && args is [ZLinkStoreKey key, ..]
                && key == _targetKey
                && _beforeRead() is { } pending
            )
            {
                var cancellationToken =
                    args.Length > 1 && args[1] is CancellationToken ct
                        ? ct
                        : CancellationToken.None;
                return InterceptAsync(key, pending, cancellationToken);
            }
            return targetMethod!.Invoke(_inner, args);
        }

        private async ValueTask<ZLinkStoreReadResult> InterceptAsync(
            ZLinkStoreKey key,
            ValueTask pending,
            CancellationToken cancellationToken
        )
        {
            await pending.ConfigureAwait(false);
            return await _inner.ReadAsync(key, cancellationToken).ConfigureAwait(false);
        }
    }

    private class MutableOwnerStore : DispatchProxy
    {
        private Func<IReadOnlyList<ZLinkMeshNodeDescriptor>> _descriptors = null!;
        private Func<ZLinkLocationOwnerToken> _lease = null!;
        private TimeProvider _time = TimeProvider.System;

        internal static IZLinkLocationRepository Create(
            Func<IReadOnlyList<ZLinkMeshNodeDescriptor>> descriptors,
            Func<ZLinkLocationOwnerToken> lease,
            TimeProvider time
        )
        {
            var proxy = Create<IZLinkLocationRepository, MutableOwnerStore>();
            var state = (MutableOwnerStore)(object)proxy;
            state._descriptors = descriptors;
            state._lease = lease;
            state._time = time;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            return targetMethod?.Name switch
            {
                nameof(IZLinkLocationRepository.ListMeshNodesAsync) => ValueTask.FromResult(
                    new ZLinkLocationPage<ZLinkMeshNodeDescriptor>(_descriptors(), null)
                ),
                nameof(IZLinkLocationRepository.ReadOwnerLeaseAsync) =>
                    ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                        (string?)args![0] == _lease().OwnerId
                            ? new ZLinkOwnerLeaseReadResult.Found(
                                _lease(),
                                _time.GetUtcNow() + LeaseTtl,
                                _time.GetUtcNow()
                            )
                            : new ZLinkOwnerLeaseReadResult.Missing()
                    ),
                _ => throw new NotSupportedException(targetMethod?.Name),
            };
        }
    }

    private sealed class SwitchableProviderStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        internal bool FailAll { get; set; }
        internal Func<ZLinkStoreKey, bool>? FailRead { get; set; }
        internal Func<
            ZLinkStoreScanRequest,
            CancellationToken,
            ValueTask<ZLinkStoreScanResult?>
        >? OnScan { get; set; }

        internal Func<ZLinkStoreKey, Task?>? OnRead { get; set; }

        private static void ThrowOutage() =>
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "store offline",
                innerException: new IOException("connection closed")
            );

        private void ThrowIfOutage()
        {
            if (FailAll)
                ThrowOutage();
        }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            ThrowIfOutage();
            if (FailRead?.Invoke(key) == true)
                ThrowOutage();
            if (OnRead?.Invoke(key) is { } hold)
                await hold.ConfigureAwait(false);
            return await inner.ReadAsync(key, cancellationToken).ConfigureAwait(false);
        }

        public async ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            ThrowIfOutage();
            if (OnScan is { } handler)
            {
                var intercepted = await handler(request, cancellationToken).ConfigureAwait(false);
                if (intercepted is not null)
                    return intercepted;
            }
            return await inner.ScanAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            ThrowIfOutage();
            return inner.WriteAsync(request, cancellationToken);
        }
    }

    private class GatedAuthorityReadStore : DispatchProxy
    {
        private IZLinkLocationRepository _inner = null!;
        private int _readCount;
        internal volatile bool HoldNextRead;
        internal int ReadCount => Volatile.Read(ref _readCount);
        internal readonly TaskCompletionSource Entered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal readonly TaskCompletionSource Release = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal static IZLinkLocationRepository Create(IZLinkLocationRepository inner)
        {
            var proxy = Create<IZLinkLocationRepository, GatedAuthorityReadStore>();
            ((GatedAuthorityReadStore)(object)proxy)._inner = inner;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod!.Name == nameof(IZLinkLocationRepository.ReadTypedAuthorityAsync))
            {
                Interlocked.Increment(ref _readCount);
                if (HoldNextRead)
                {
                    HoldNextRead = false;
                    return ReadHeldAsync((ZLinkAuthorityKey)args![0]!, (CancellationToken)args[1]!);
                }
            }
            return targetMethod.Invoke(_inner, args);
        }

        private async ValueTask<ZLinkAuthorityReadResult> ReadHeldAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken
        )
        {
            Entered.TrySetResult();
            await Release.Task.ConfigureAwait(false);
            return await _inner
                .ReadTypedAuthorityAsync(key, cancellationToken)
                .ConfigureAwait(false);
        }
    }
}
