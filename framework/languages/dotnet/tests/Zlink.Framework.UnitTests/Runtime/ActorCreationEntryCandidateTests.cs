using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Configuration.Builders;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

//  Actor model §6.3: a new Actor is created only on an Object Server whose
//  registered Entry Spot type accepts that Actor stable type
//  (descriptor capability `entryAccepted`, Location runtime §5).
public sealed partial class EntrySpotActorDispatchTests
{
    private static readonly RoutingId AcceptingNodeRid = RoutingId.From("accepting-node");

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActorCapability_PublishesEntryAcceptedFromRegisteredEntrySpotType(
        bool entryAcceptsActor
    )
    {
        //  The MeshNode descriptor factory is the one publication path; the
        //  stored Location Store row carries the canonical `entryAccepted`.
        var provider = new ZLinkInMemoryProviderLocationStore(new ManualTimeProvider());
        var store = new ZLinkProviderLocationRepository(provider);
        var owner = await store.ClaimLiveOwnerAsync("capability-owner", TimeSpan.FromMinutes(1));
        var descriptor = CreateNodeDescriptor(
            new ZLinkFrameworkRegistration(),
            AcceptingNodeRid,
            entryAcceptsActor ? typeof(AcceptingProbeEntrySpot) : typeof(ProbeEntrySpot)
        ) with
        {
            OwnerId = owner.OwnerId,
            LeaseGeneration = owner.LeaseGeneration,
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (await store.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)).Status
        );

        var read = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(
                ZLinkProviderLocationRepository.MeshKey("entry", AcceptingNodeRid)
            )
        );
        using var parsed = JsonDocument.Parse(read.Value.Bytes);
        var capability = Assert.Single(
            parsed
                .RootElement.GetProperty("descriptor")
                .GetProperty("objectCapabilities")
                .EnumerateArray()
        );

        Assert.Equal("actor", capability.GetProperty("objectKind").GetString());
        Assert.Equal("probe", capability.GetProperty("stableType").GetString());
        Assert.True(
            capability.TryGetProperty("entryAccepted", out var entryAccepted),
            capability.GetRawText()
        );
        Assert.Equal(entryAcceptsActor, entryAccepted.GetBoolean());
    }

    [Theory]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Disabled), false)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Disabled), true)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Recreate), false)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Recreate), true)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Snapshot), false)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Snapshot), true)]
    public async Task EndedActorGetOrCreateUsesRemoteFactoryTarget(
        string targetPolicyName,
        bool inMemory
    )
    {
        var targetPolicy = Enum.Parse<ZLinkObjectMaintenancePolicyKind>(targetPolicyName);
        var actorId = $"split-player-{targetPolicy}-{inMemory}";
        var time = new ManualTimeProvider();
        var node = new CapturingSpotNode();
        AdmitAcceptingPeer(node);
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            preseedActorOwnership: false,
            includeEntrySpotActivation: false,
            locationTimeProvider: time,
            objectClient: true,
            inMemoryLocationStore: inMemory
        );
        RemoteActorTargetHarness? target = null;
        try
        {
            var store = RequireLocationStore(runtime);
            var prior = await ProviderLocationRepositoryAuthorityTests.SeedExpiredPlayerAsync(
                PeerRepository(runtime),
                time,
                actorId,
                targetPolicy
            );
            await AssertActorCapabilityPolicyAsync(
                store,
                RoutingId.From("source"),
                "player",
                targetPolicy,
                expectedEntryAccepted: false
            );
            target = await StartRemoteActorTargetAsync(runtime, time, inMemory, targetPolicy);
            await AssertActorCapabilityPolicyAsync(
                store,
                target.Node.RoutingId,
                "player",
                targetPolicy,
                expectedEntryAccepted: true
            );
            RouteRemoteCreatesToTarget(node, target);
            var manager = new ZLinkActorManagerService(runtime);
            var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await manager.GetOrCreate(actorId, "player").InMesh("entry").Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
            Assert.Empty(target.FactoryActorIds);
            Assert.Equal(
                1,
                Assert
                    .Single(
                        await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                        row => row.Rid == RoutingId.From("source")
                    )
                    .Capacity.Actors.Active
            );
            await PassReleaseWaitAsync(runtime, target.LocationRuntime, time);

            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await manager.GetOrCreate(actorId, "player").InMesh("entry").Async()
            );
            Assert.Equal(target.Node.RoutingId, created.Actor.NodeRid);
            Assert.True(created.Actor.ObjectGeneration > prior.ObjectGeneration);
            var after = await ReadAuthorityAsync(
                store,
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            );
            Assert.Equal(target.OwnerToken.OwnerId, after.OwnerId);
            Assert.NotEqual(prior.TargetOwner.OwnerId, after.OwnerId);
            Assert.Equal(actorId, Assert.Single(target.FactoryActorIds));
            Assert.Empty(node.CreatedActors);
            Assert.Single(target.Node.CreatedActors);
            Assert.Equal(
                0,
                Assert
                    .Single(
                        await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                        row => row.Rid == RoutingId.From("source")
                    )
                    .Capacity.Actors.Active
            );
        }
        finally
        {
            if (target is not null)
                await target.Runtime.StopAsync(CancellationToken.None);
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Disabled), false)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Disabled), true)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Recreate), false)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Recreate), true)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Snapshot), false)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Snapshot), true)]
    public async Task EndedActorGetOrCreateWithoutCandidateReleasesAuthorityAndCapacity(
        string targetPolicyName,
        bool inMemory
    )
    {
        var targetPolicy = Enum.Parse<ZLinkObjectMaintenancePolicyKind>(targetPolicyName);
        var actorId = $"no-target-player-{targetPolicy}-{inMemory}";
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var time = new ManualTimeProvider();
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            preseedActorOwnership: false,
            includeEntrySpotActivation: false,
            locationTimeProvider: time,
            objectClient: true,
            inMemoryLocationStore: inMemory
        );
        try
        {
            var store = RequireLocationStore(runtime);
            var prior = await ProviderLocationRepositoryAuthorityTests.SeedExpiredPlayerAsync(
                PeerRepository(runtime),
                time,
                actorId,
                targetPolicy
            );
            await AssertActorCapabilityPolicyAsync(
                store,
                RoutingId.From("source"),
                "player",
                targetPolicy,
                expectedEntryAccepted: false
            );
            var manager = new ZLinkActorManagerService(runtime);
            var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await manager.GetOrCreate(actorId, "player").InMesh("entry").Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
            var stillFound = await ReadAuthorityAsync(store, key);
            Assert.Equal(prior.ObjectGeneration, stillFound.ObjectGeneration);
            Assert.Equal(
                1,
                Assert
                    .Single(
                        await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                        row => row.Rid == RoutingId.From("source")
                    )
                    .Capacity.Actors.Active
            );
            Assert.Empty(node.CreatedActors);

            await PassReleaseWaitAsync(runtime, time);

            var unavailable = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await manager.GetOrCreate(actorId, "player").InMesh("entry").Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, unavailable.Kind);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
            Assert.Equal(
                0,
                Assert
                    .Single(
                        await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                        row => row.Rid == RoutingId.From("source")
                    )
                    .Capacity.Actors.Active
            );
            Assert.Empty(node.CreatedActors);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Disabled), false)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Disabled), true)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Recreate), false)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Recreate), true)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Snapshot), false)]
    [InlineData(nameof(ZLinkObjectMaintenancePolicyKind.Snapshot), true)]
    public async Task EndedActorGetOrCreateOccupyingLastSlotReleasesAndRecreates(
        string targetPolicyName,
        bool inMemory
    )
    {
        var targetPolicy = Enum.Parse<ZLinkObjectMaintenancePolicyKind>(targetPolicyName);
        var actorId = $"last-slot-actor-{targetPolicy}-{inMemory}";
        var blockerActorId = $"last-slot-blocker-{targetPolicy}-{inMemory}";
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var blockerKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(blockerActorId);
        var time = new ManualTimeProvider();
        var node = new CapturingSpotNode();
        AdmitAcceptingPeer(node);
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            preseedActorOwnership: false,
            includeEntrySpotActivation: false,
            locationTimeProvider: time,
            objectClient: true,
            inMemoryLocationStore: inMemory
        );
        RemoteActorTargetHarness? target = null;
        try
        {
            var store = RequireLocationStore(runtime);
            var peer = PeerRepository(runtime);
            var prior = await ProviderLocationRepositoryAuthorityTests.SeedExpiredPlayerAsync(
                peer,
                time,
                actorId,
                targetPolicy
            );
            await AssertActorCapabilityPolicyAsync(
                store,
                RoutingId.From("source"),
                "player",
                targetPolicy,
                expectedEntryAccepted: false
            );
            target = await StartRemoteActorTargetAsync(
                runtime,
                time,
                inMemory,
                targetPolicy,
                actorLimit: 1
            );
            await AssertActorCapabilityPolicyAsync(
                store,
                target.Node.RoutingId,
                "player",
                targetPolicy,
                expectedEntryAccepted: true
            );
            var targetStore = RequireLocationStore(target.Runtime);
            var blocker = Assert
                .IsType<ZLinkObjectReserveResult.Reserved>(
                    await targetStore.ReserveAsync(
                        new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.Actor,
                            blockerKey,
                            "player",
                            ReadOnlyMemory<byte>.Empty,
                            new ZLinkMeshNodeDescriptorKey("entry", target.Node.RoutingId),
                            target.LifecycleGeneration,
                            target.OwnerToken,
                            ZLinkActorAuthorityPayloadCodec.Encode(
                                new ZLinkActorAuthorityPayload(
                                    ZLinkActorAuthorityState.Creating,
                                    "player",
                                    blockerActorId,
                                    $"entry:{target.Node.RoutingId}",
                                    target.LifecycleGeneration,
                                    ZLinkSpotKind.Entry,
                                    target.OwnerToken.OwnerId,
                                    checked((ulong)target.OwnerToken.LeaseGeneration),
                                    "entry",
                                    target.Node.RoutingId,
                                    target.LifecycleGeneration
                                )
                            ),
                            new ZLinkCapacityVector(1, 0, null)
                        )
                    )
                )
                .Reservation;
            Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await targetStore.CommitAsync(
                    blocker,
                    ZLinkActorAuthorityPayloadCodec.Encode(
                        new ZLinkActorAuthorityPayload(
                            ZLinkActorAuthorityState.Ready,
                            "player",
                            blockerActorId,
                            $"entry:{target.Node.RoutingId}",
                            target.LifecycleGeneration,
                            ZLinkSpotKind.Entry,
                            target.OwnerToken.OwnerId,
                            checked((ulong)target.OwnerToken.LeaseGeneration),
                            "entry",
                            target.Node.RoutingId,
                            target.LifecycleGeneration
                        )
                    )
                )
            );
            RouteRemoteCreatesToTarget(node, target);
            var manager = new ZLinkActorManagerService(runtime);

            var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await manager.GetOrCreate(actorId, "player").InMesh("entry").Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
            Assert.Empty(target.FactoryActorIds);
            Assert.Equal(
                prior.ObjectGeneration,
                (await ReadAuthorityAsync(store, key)).ObjectGeneration
            );
            Assert.Equal(
                1,
                Assert
                    .Single(
                        await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                        row => row.Rid == RoutingId.From("source")
                    )
                    .Capacity.Actors.Active
            );

            await PassReleaseWaitAsync(runtime, target.LocationRuntime, time);

            var full = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await manager.GetOrCreate(actorId, "player").InMesh("entry").Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, full.Kind);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
            Assert.Equal(
                0,
                Assert
                    .Single(
                        await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                        row => row.Rid == RoutingId.From("source")
                    )
                    .Capacity.Actors.Active
            );
            Assert.Empty(target.FactoryActorIds);

            var blockerSnapshot = await ReadAuthorityAsync(store, blockerKey);
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                await store.CompareExchangeAuthorityAsync(
                    blockerKey,
                    blockerSnapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Delete()
                )
            );
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await manager.GetOrCreate(actorId, "player").InMesh("entry").Async()
            );
            Assert.Equal(AcceptingNodeRid, created.Actor.NodeRid);
            Assert.True(created.Actor.ObjectGeneration > prior.ObjectGeneration);
            Assert.Equal(actorId, Assert.Single(target.FactoryActorIds));
            Assert.Equal(target.OwnerToken.OwnerId, (await ReadAuthorityAsync(store, key)).OwnerId);
            Assert.Empty(node.CreatedActors);
            Assert.Single(target.Node.CreatedActors);
        }
        finally
        {
            if (target is not null)
                await target.Runtime.StopAsync(CancellationToken.None);
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ActorCreate_SelectsOnlyNodeWhoseEntrySpotAcceptsActorType()
    {
        //  The local node registers the "probe" factory but its Entry Spot
        //  accepts no Actor type; only the remote node's Entry accepts "probe".
        var node = new CapturingSpotNode();
        AdmitAcceptingPeer(node);
        var (runtime, _) = await CreateStartedRuntimeAsync(node, preseedActorOwnership: false);
        try
        {
            var store = RequireLocationStore(runtime);
            var local = Assert.Single(
                (await store.ListMeshNodesAsync("entry", new ZLinkPageRequest(100))).Items,
                descriptor => descriptor.Rid == node.RoutingId
            );
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                (
                    await store.UpdateMeshNodeAsync(
                        local with
                        {
                            DescriptorRevision = checked(local.DescriptorRevision + 1),
                            ObjectCapabilities = CreateNodeDescriptor(
                                runtime.Registration,
                                node.RoutingId,
                                typeof(ProbeEntrySpot)
                            ).ObjectCapabilities,
                        },
                        ZLinkLocationWriteIntent.Renew
                    )
                ).Status
            );
            await PublishAcceptingNodeAsync(runtime, store);
            var remoteCreates = HandleRemoteCreatesOnAcceptingNode(node, runtime, store);
            var manager = new ZLinkActorManagerService(runtime);

            for (var index = 0; index < 4; index++)
            {
                var result = await manager
                    .Create($"entry-candidate-{index}", "probe")
                    .InMesh("entry")
                    .Async();

                var created = Assert.IsType<ZLinkActorCreateResult.Created>(result);
                Assert.Equal(AcceptingNodeRid, created.Actor.NodeRid);
                Assert.False(runtime.TryGetCreatedActorState($"entry-candidate-{index}", out _));
            }
            Assert.Equal(4, remoteCreates.Count);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ActorCreate_StaleDescriptorTargetRefusesBeforeFactoryAndRequesterSelectsAnother()
    {
        //  The local descriptor is stale: it still claims an Entry Spot that
        //  accepts "probe", but the local registration accepts no Actor type.
        //  The local target must end the creation before the factory runs,
        //  and the requester excludes that host run generation and creates
        //  the Actor on the remaining accepting node within the deadline.
        var node = new CapturingSpotNode();
        AdmitAcceptingPeer(node);
        var (runtime, _) = await CreateStartedRuntimeAsync(node, preseedActorOwnership: false);
        try
        {
            var store = RequireLocationStore(runtime);
            var accepting = await PublishAcceptingNodeAsync(runtime, store);
            var local = Assert.Single(
                (await store.ListMeshNodesAsync("entry", new ZLinkPageRequest(100))).Items,
                descriptor => descriptor.Rid == node.RoutingId
            );
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                (
                    await store.UpdateMeshNodeAsync(
                        local with
                        {
                            DescriptorRevision = checked(local.DescriptorRevision + 1),
                            ObjectCapabilities = accepting.ObjectCapabilities,
                        },
                        ZLinkLocationWriteIntent.Renew
                    )
                ).Status
            );
            var remoteCreates = HandleRemoteCreatesOnAcceptingNode(node, runtime, store);
            var manager = new ZLinkActorManagerService(runtime);

            for (var index = 0; index < 4; index++)
            {
                var actorId = $"stale-entry-candidate-{index}";
                var result = await manager.Create(actorId, "probe").InMesh("entry").Async();

                var created = Assert.IsType<ZLinkActorCreateResult.Created>(result);
                Assert.Equal(AcceptingNodeRid, created.Actor.NodeRid);
                Assert.False(runtime.TryGetCreatedActorState(actorId, out _));
                var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                    await store.ReadAuthorityAsync(
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                    )
                );
                Assert.Equal(AcceptingNodeRid, authority.Snapshot.Allocation.Descriptor.Rid);
            }
            Assert.Equal(4, remoteCreates.Count);
            //  The native Actor is created right before the factory runs.
            Assert.Empty(node.CreatedActors);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static void AdmitAcceptingPeer(CapturingSpotNode node) =>
        node.AdmittedMeshPeers.Add(
            new MeshNodePeer(
                1,
                MeshPeerSource.Discovery,
                MeshPeerState.Admitted,
                AcceptingNodeRid,
                1,
                1,
                $"inproc://{AcceptingNodeRid}",
                1,
                0,
                1
            )
        );

    private static ZLinkMeshNodeDescriptor CreateNodeDescriptor(
        ZLinkFrameworkRegistration framework,
        RoutingId rid,
        Type entrySpotType,
        string actorType = "probe"
    )
    {
        var registration = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "entry",
            RoutingId = rid,
            Router = new ZLinkSpotRouterCapabilityRegistration { BindEndpoint = $"inproc://{rid}" },
            EntrySpotType = entrySpotType,
        };
        new ZLinkMeshNodeBuilder(registration)
            .Objects()
            .Server()
            .AddActorFactory<ProbeActor, ProbeActorFactory>(
                actorType,
                factory => factory.DisableRelocation()
            );
        return ZLinkMeshNodeDescriptorFactory.Create(
            framework,
            registration,
            rid,
            lifecycleGeneration: 1,
            endpoint: $"inproc://{rid}",
            entrySpotId: $"entry:{rid}",
            descriptorRevision: 1,
            ZLinkFrameworkRuntimeState.Serving
        );
    }

    private static async Task<ZLinkMeshNodeDescriptor> PublishAcceptingNodeAsync(
        ZLinkFrameworkRuntime runtime,
        IZLinkLocationRepository store,
        string actorType = "probe",
        ZLinkObjectMaintenancePolicyKind policy = ZLinkObjectMaintenancePolicyKind.Disabled
    )
    {
        var owner = await PeerRepository(runtime)
            .ClaimLiveOwnerAsync("accepting-owner", TimeSpan.FromMinutes(1));
        var descriptor = CreateNodeDescriptor(
            runtime.Registration,
            AcceptingNodeRid,
            typeof(AcceptingProbeEntrySpot),
            actorType
        ) with
        {
            OwnerId = owner.OwnerId,
            LeaseGeneration = owner.LeaseGeneration,
        };
        descriptor = descriptor with
        {
            ObjectCapabilities = descriptor
                .ObjectCapabilities.Select(capability =>
                    capability.ObjectKind == ZLinkPlacementObjectKind.Actor
                    && capability.StableType == actorType
                        ? capability with
                        {
                            Policy = policy,
                            HasSnapshotAdapter =
                                policy == ZLinkObjectMaintenancePolicyKind.Snapshot,
                        }
                        : capability
                )
                .ToArray(),
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (await store.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)).Status
        );
        return descriptor;
    }

    //  The accepting node is remote: its target commits the reserved creation
    //  in the shared Location Store and answers Created.
    private static List<string> HandleRemoteCreatesOnAcceptingNode(
        CapturingSpotNode node,
        ZLinkFrameworkRuntime runtime,
        IZLinkLocationRepository store
    )
    {
        var creates = new List<string>();
        node.ActorCreateRemoteHandler = async (
            targetRid,
            targetGeneration,
            actorId,
            stableType,
            operation,
            _,
            _,
            deadlineUnixMs,
            _,
            _
        ) =>
        {
            Assert.Equal(AcceptingNodeRid, targetRid);
            lock (creates)
                creates.Add(actorId);
            var targetDescriptor = Assert.Single(
                (await store.ListMeshNodesAsync("entry", default)).Items,
                item => item.Rid == targetRid
            );
            var targetOwner = new ZLinkLocationOwnerToken(
                targetDescriptor.OwnerId,
                targetDescriptor.LeaseGeneration
            );
            var reserved = Assert
                .IsType<ZLinkObjectReserveResult.Reserved>(
                    await store.ReserveAsync(
                        new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.Actor,
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                            stableType,
                            ReadOnlyMemory<byte>.Empty,
                            new ZLinkMeshNodeDescriptorKey("entry", targetRid),
                            targetGeneration,
                            targetOwner,
                            ZLinkActorAuthorityPayloadCodec.Encode(
                                new ZLinkActorAuthorityPayload(
                                    ZLinkActorAuthorityState.Creating,
                                    stableType,
                                    actorId,
                                    $"entry:{targetRid}",
                                    1,
                                    ZLinkSpotKind.Entry,
                                    targetOwner.OwnerId,
                                    checked((ulong)targetOwner.LeaseGeneration),
                                    "entry",
                                    targetRid,
                                    targetGeneration
                                )
                            ),
                            new ZLinkCapacityVector(1, 0, null)
                        )
                        {
                            OperationId = operation,
                        }
                    )
                )
                .Reservation;
            var actor = new ActorRef(actorId, reserved.ObjectGeneration, "entry", targetRid);
            var completed = await store.CompleteCreationAsync(
                reserved,
                new ZLinkObjectCreationCompletion.Created(
                    ZLinkActorAuthorityPayloadCodec.Encode(
                        new ZLinkActorAuthorityPayload(
                            ZLinkActorAuthorityState.Ready,
                            stableType,
                            actorId,
                            $"entry:{targetRid}",
                            1,
                            ZLinkSpotKind.Entry,
                            targetOwner.OwnerId,
                            checked((ulong)targetOwner.LeaseGeneration),
                            "entry",
                            targetRid,
                            targetGeneration
                        )
                    ),
                    new ZLinkCreationTerminalPublication(
                        operation,
                        ZLinkActorCreationTerminalCodec.Encode(
                            new ActorCreateOperationTerminal(
                                RequestResult.Ok,
                                Pb.FrameworkErrorCode.Unspecified,
                                new ActorCreateCompletion(ActorCreateResult.Created, actor)
                            )
                        ),
                        DateTimeOffset
                            .FromUnixTimeMilliseconds(checked((long)deadlineUnixMs))
                            .AddMinutes(1)
                    )
                )
            );
            Assert.IsType<ZLinkObjectCreationCompleteResult.Created>(completed);
            return (
                new ActorCreateCompletion(ActorCreateResult.Created, actor),
                Array.Empty<Message>()
            );
        };
        return creates;
    }

    private async Task<RemoteActorTargetHarness> StartRemoteActorTargetAsync(
        ZLinkFrameworkRuntime sourceRuntime,
        ManualTimeProvider time,
        bool inMemory,
        ZLinkObjectMaintenancePolicyKind policy,
        int actorLimit = 0
    )
    {
        var locationOptions = new ZLinkLocationOptions
        {
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(1),
        };
        IZLinkLocationRepository targetStore = inMemory
            ? RequireLocationStore(sourceRuntime)
            : new ZLinkProviderLocationRepository(
                sourceRuntime.Registration.Locations.StoreInstance!,
                time,
                locationOptions.OwnerLeaseFencingMargin * 3
            );
        await targetStore.ClaimLiveOwnerAsync(
            $"accepting-target-{policy}-{inMemory}",
            TimeSpan.FromMinutes(5)
        );
        var leaseTracker = new ZLinkOwnerLeaseTracker(targetStore, locationOptions, time);
        var locationResolvers = new ZLinkStoreLocationResolvers(
            targetStore,
            leaseTracker,
            options: locationOptions
        );
        var locationRuntime = new ZLinkLocationRuntime(locationOptions, targetStore, time);
        _locationResources.Push(locationRuntime);
        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var locationLifecycle = new ZLinkLocationLifecycle(locationRuntime, locationResolvers);
        _locationResources.Push(locationLifecycle);

        var factoryActorIds = new List<string>();
        void OnFactoryCreate(IZLinkActorContext context)
        {
            lock (factoryActorIds)
                factoryActorIds.Add(context.ActorId);
        }

        ZLinkFrameworkRuntime? targetRuntime = null;
        var services = new ServiceCollection()
            .AddSingleton(time)
            .AddSingleton<IZLinkAutoConnectTopologyQuery>(KnownRouteMeshTopology.Instance)
            .AddSingleton(locationRuntime)
            .AddSingleton(locationLifecycle)
            .AddSingleton(leaseTracker)
            .AddSingleton(locationResolvers)
            .AddSingleton<IZLinkMeshNodeLocationResolver>(locationResolvers)
            .AddSingleton(
                new ZLinkLocationAddressResolvers(locationResolvers, new ZLinkSpotHandleRegistry())
            )
            .AddSingleton<Action<IZLinkActorContext>>(OnFactoryCreate)
            .AddTransient<ProbeActorFactory>()
            .AddTransient<ProbeActorRelocationAdapter>()
            .AddSingleton<ZLinkFrameworkRuntime>(_ => targetRuntime!)
            .AddSingleton<IZLinkRouteClient>(_ => new ZLinkRouteClient(targetRuntime!))
            .BuildServiceProvider();

        var registration = new ZLinkFrameworkRegistration
        {
            TimeProvider = time,
            DefaultRequestTimeout = TimeSpan.FromSeconds(1),
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.Locations.StoreInstance = sourceRuntime.Registration.Locations.StoreInstance;
        registration.Locations._repository = targetStore;
        registration.Locations.RelocationStoreInstance = new InMemoryRelocationStore();
        registration.SpotNodes["entry"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "entry",
            RoutingId = AcceptingNodeRid,
            Router = new ZLinkSpotRouterCapabilityRegistration
            {
                BindEndpoint = $"inproc://{AcceptingNodeRid}",
                AcquisitionMode = ZLinkPeerAcquisitionMode.AutoConnect,
            },
            EntrySpotType = typeof(AcceptingProbeEntrySpot),
            ActorLimit = actorLimit,
        };
        new ZLinkMeshNodeBuilder(registration.SpotNodes["entry"])
            .Objects()
            .Server()
            .AddActorFactory<ProbeActor, ProbeActorFactory>(
                "player",
                factory =>
                {
                    switch (policy)
                    {
                        case ZLinkObjectMaintenancePolicyKind.Disabled:
                            factory.DisableRelocation();
                            break;
                        case ZLinkObjectMaintenancePolicyKind.Recreate:
                            factory.RecreateOnRelocation();
                            break;
                        case ZLinkObjectMaintenancePolicyKind.Snapshot:
                            factory.PreserveStateWith<ProbeActorRelocationAdapter>();
                            break;
                        default:
                            throw new ArgumentOutOfRangeException(nameof(policy), policy, null);
                    }
                }
            );
        registration.ActorCatalog.Build(registration.SpotNodes.Values);

        var targetNode = new CapturingSpotNode();
        targetRuntime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(targetNode),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        targetNode.ActorPacketRuntime = targetRuntime;
        targetNode.NodeDisposeHandler = async () =>
        {
            _ = await locationLifecycle
                .RemoveMeshNodeDescriptorAsync(
                    new ZLinkMeshNodeDescriptorKey("entry", AcceptingNodeRid)
                )
                .ConfigureAwait(false);
        };
        await targetRuntime.StartAsync(CancellationToken.None);
        var preparing = Assert.Single(
            (await targetStore.ListMeshNodesAsync("entry", default)).Items,
            item => item.Rid == AcceptingNodeRid
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await locationRuntime.WriteDescriptorAsync(
                    preparing with
                    {
                        DescriptorRevision = checked(preparing.DescriptorRevision + 1),
                        State = ZLinkFrameworkRuntimeState.Serving,
                    },
                    ZLinkLocationWriteIntent.Renew
                )
            ).Status
        );
        return new RemoteActorTargetHarness(
            targetRuntime,
            targetNode,
            locationRuntime,
            locationRuntime.OwnerToken,
            preparing.LifecycleGeneration,
            factoryActorIds
        );
    }

    private static async Task PassReleaseWaitAsync(
        ZLinkFrameworkRuntime sourceRuntime,
        ZLinkLocationRuntime targetLocations,
        ManualTimeProvider time
    )
    {
        var sourceLocations = sourceRuntime.Services.GetRequiredService<ZLinkLocationRuntime>();
        for (var passed = 0; passed < 35; passed += 5)
        {
            Assert.True(await sourceLocations.RenewOwnerLeaseOnceAsync());
            Assert.True(await targetLocations.RenewOwnerLeaseOnceAsync());
            time.Advance(TimeSpan.FromSeconds(5));
        }
    }

    private static void RouteRemoteCreatesToTarget(
        CapturingSpotNode sourceNode,
        RemoteActorTargetHarness target
    ) =>
        sourceNode.ActorCreateRemoteHandler = async (
            targetRid,
            targetGeneration,
            actorId,
            stableType,
            operation,
            contentType,
            payload,
            deadlineUnixMs,
            _,
            cancellationToken
        ) =>
        {
            Assert.Equal(target.Node.RoutingId, targetRid);
            var terminal = await target
                .Node.ActorCreateOperationTarget!.CreateAsync(
                    new ActorCreateOperation(
                        1,
                        new MeshOperationId(operation.OperationIdHigh, operation.OperationIdLow),
                        operation.SourceNodeRid,
                        operation.SourceNodeGeneration,
                        actorId,
                        stableType,
                        deadlineUnixMs,
                        targetRid,
                        targetGeneration,
                        contentType,
                        payload
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (terminal.Result != RequestResult.Ok || terminal.Completion is null)
                throw new ZLinkFrameworkException(
                    ZLinkBackendSpotNodeWrapper.MapLifecycleFailure(
                        (int)terminal.Result,
                        (int)terminal.FailureCode
                    ),
                    $"Remote Actor create failed with '{terminal.Result}'/'{terminal.FailureCode}'."
                )
                {
                    FrameworkFailureCode = (int)terminal.FailureCode,
                };
            return (terminal.Completion, Array.Empty<Message>());
        };

    private static async Task AssertActorCapabilityPolicyAsync(
        IZLinkLocationRepository store,
        RoutingId rid,
        string actorType,
        ZLinkObjectMaintenancePolicyKind expectedPolicy,
        bool expectedEntryAccepted
    )
    {
        var descriptor = Assert.Single(
            await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
            row => row.Rid == rid
        );
        var capability = Assert.Single(
            descriptor.ObjectCapabilities,
            item =>
                item.ObjectKind == ZLinkPlacementObjectKind.Actor && item.StableType == actorType
        );
        Assert.Equal(expectedPolicy, capability.Policy);
        Assert.Equal(
            expectedPolicy == ZLinkObjectMaintenancePolicyKind.Snapshot,
            capability.HasSnapshotAdapter
        );
        Assert.Equal(expectedEntryAccepted, capability.EntryAccepted);
    }

    private sealed record RemoteActorTargetHarness(
        ZLinkFrameworkRuntime Runtime,
        CapturingSpotNode Node,
        ZLinkLocationRuntime LocationRuntime,
        ZLinkLocationOwnerToken OwnerToken,
        ulong LifecycleGeneration,
        List<string> FactoryActorIds
    );

    private sealed class ProbeActorRelocationAdapter : IZLinkActorRelocationAdapter<ProbeActor>
    {
        public ValueTask<byte[]> CaptureAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(Array.Empty<byte>());

        public ValueTask RestoreAsync(
            ProbeActor actor,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class AcceptingProbeEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<ProbeActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }
}
