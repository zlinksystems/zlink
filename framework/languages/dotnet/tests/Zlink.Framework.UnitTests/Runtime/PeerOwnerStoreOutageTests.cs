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
        leases.PeerOwners.BindLocalOwner(() => selfFence);
        var peers = new ZLinkStoreLocationResolvers(store, leases, options: options);
        var pump = new ZLinkMeshDispatchPump(null!, new ZLinkMeshCompletionTable());
        pump.SetRequestSourceAcceptance(
            new ZLinkRequestSourceFenceResolver(peers, leases, meshName)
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

        internal static IZLinkLocationRepository Create(
            IZLinkLocationRepository inner,
            Action onReadAuthority
        )
        {
            var proxy = Create<IZLinkLocationRepository, OutageProxy>();
            var state = (OutageProxy)(object)proxy;
            state._inner = inner;
            state._onReadAuthority = onReadAuthority;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name == nameof(IZLinkLocationRepository.ReadTypedAuthorityAsync))
                _onReadAuthority();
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
