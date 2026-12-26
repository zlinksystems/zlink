using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.LocationProvider;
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
        var backing = new ZLinkInMemoryLocationStore(time);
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
        var backing = new ZLinkInMemoryLocationStore(time);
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
        var backing = new ZLinkInMemoryProviderLocationStore(time);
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
        var backing = new ZLinkInMemoryProviderLocationStore(time);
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
        const ulong peerGeneration = 7;
        var time = new ManualTimeProvider();
        var confirmedStoreTime = time.GetUtcNow();
        var descriptor = new ZLinkMeshNodeDescriptor(
            meshName,
            peerRid,
            peerGeneration,
            1,
            "tcp://127.0.0.1:7450",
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
        await using var node = new ZLinkManagedMeshNode(context, meshName);
        node.SetRoutingId(localRid);
        node.PeerOwnerPrefetchCallback = resolver.Prefetch;
        node.Start();

        var admission = new ZLinkServiceWireCodec.AdmissionRecord(
            meshName,
            ZLinkServiceSecurityIdentity.Plaintext,
            "tcp://127.0.0.1:7450",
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
        node.ConnectPeer("tcp://127.0.0.1:7450", peerRid);

        // Admission must return immediately even while the Store descriptor read stays blocked.
        node.ProcessAdmission(
            peerRid,
            1,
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
        var backing = new ZLinkInMemoryLocationStore(time);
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
        var backing = new ZLinkInMemoryLocationStore(time);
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
        var backing = new ZLinkInMemoryLocationStore(time);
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
    public async Task AgedActorRouteFallsBackOnLeaseCommunicationFailureWhenVersionUnchanged()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationStore(time);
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
        var backing = new ZLinkInMemoryLocationStore(time);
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
            // Case 1: all waiters cancel before the shared read faults.
            var peerValues = new ZLinkPeerOwnerValues();
            var started1 = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var release1 = new TaskCompletionSource<IReadOnlyList<ZLinkMeshNodeDescriptor>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var cts1 = new CancellationTokenSource();
            using var cts2 = new CancellationTokenSource();
            var w1 = peerValues
                .ResolveAsync(
                    "mesh",
                    RoutingId.From("cancel-all-peer"),
                    1,
                    (_, _) =>
                    {
                        started1.TrySetResult();
                        return new ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>>(release1.Task);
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
            await started1.Task.WaitAsync(TimeSpan.FromSeconds(5));
            cts1.Cancel();
            cts2.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => w1);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => w2);
            var allCancelledFault = new InvalidOperationException("shared-all-cancelled-fault");
            release1.TrySetException(allCancelledFault);

            // Case 2: one of two waiters cancels; remaining waiter receives the original fault.
            var started2 = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var release2 = new TaskCompletionSource<IReadOnlyList<ZLinkMeshNodeDescriptor>>(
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
                        started2.TrySetResult();
                        return new ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>>(release2.Task);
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
            await started2.Task.WaitAsync(TimeSpan.FromSeconds(5));
            partialCts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);
            var partialFault = new InvalidOperationException("shared-partial-cancel-fault");
            release2.TrySetException(partialFault);
            var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => remaining);
            Assert.Same(partialFault, observed);

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            lock (unobserved)
                Assert.DoesNotContain(
                    unobserved,
                    err =>
                        err is AggregateException agg
                        && agg.InnerExceptions.Any(inner =>
                            ReferenceEquals(inner, allCancelledFault)
                            || ReferenceEquals(inner, partialFault)
                        )
                );
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    [Fact]
    public async Task ReadyInstanceSpotFallbackRefusesStateChangesBeforeHandlerStarts()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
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

    private static async ValueTask<ZLinkLocationOwnerToken> ClaimOwnerAsync(
        ZLinkInMemoryLocationStore store,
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

        private void ThrowIfOutage()
        {
            if (FailAll)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "store offline",
                    innerException: new IOException("connection closed")
                );
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            ThrowIfOutage();
            return inner.ReadAsync(key, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            ThrowIfOutage();
            return inner.ScanAsync(request, cancellationToken);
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
}
