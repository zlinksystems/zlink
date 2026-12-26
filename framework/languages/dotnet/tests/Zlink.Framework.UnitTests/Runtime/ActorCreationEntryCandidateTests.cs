using System.Text.Json;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Configuration.Builders;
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
    [InlineData(ZLinkObjectRelocationRegistration.DisabledPolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.DisabledPolicy, true)]
    [InlineData(ZLinkObjectRelocationRegistration.RecreatePolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.RecreatePolicy, true)]
    [InlineData(ZLinkObjectRelocationRegistration.SnapshotPolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.SnapshotPolicy, true)]
    public async Task EndedActorGetOrCreateUsesRemoteFactoryTarget(byte policyKind, bool inMemory)
    {
        var actorId = $"split-player-{policyKind}-{inMemory}";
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
        try
        {
            var store = RequireLocationStore(runtime);
            var prior = await ProviderLocationRepositoryAuthorityTests.SeedExpiredPlayerAsync(
                PeerRepository(runtime),
                time,
                actorId
            );
            var targetPolicy = (ZLinkObjectMaintenancePolicyKind)policyKind;
            var target = await PublishAcceptingNodeAsync(
                runtime,
                store,
                actorType: "player",
                policy: targetPolicy
            );
            var remoteCreates = HandleRemoteCreatesOnAcceptingNode(node, runtime, store);
            var manager = new ZLinkActorManagerService(runtime);
            var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await manager.GetOrCreate(actorId, "player").InMesh("entry").Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
            Assert.Empty(remoteCreates);
            Assert.Equal(
                1,
                Assert
                    .Single(
                        await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                        row => row.Rid == RoutingId.From("source")
                    )
                    .Capacity.Actors.Active
            );
            await PassReleaseWaitAsync(runtime, time);

            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await manager.GetOrCreate(actorId, "player").InMesh("entry").Async()
            );
            Assert.Equal(target.Rid, created.Actor.NodeRid);
            Assert.True(created.Actor.ObjectGeneration > prior.ObjectGeneration);
            var after = await ReadAuthorityAsync(
                store,
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            );
            Assert.NotEqual(prior.TargetOwner.OwnerId, after.OwnerId);
            Assert.Equal(actorId, Assert.Single(remoteCreates));
            Assert.Empty(node.CreatedActors);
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
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EndedActorGetOrCreateWithoutCandidateReleasesAuthorityAndCapacity(
        bool inMemory
    )
    {
        var actorId = $"no-target-player-{inMemory}";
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
                actorId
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
    [InlineData(false)]
    [InlineData(true)]
    public async Task EndedActorGetOrCreateOccupyingLastSlotReleasesAndRecreates(bool inMemory)
    {
        var actorId = $"last-slot-actor-{inMemory}";
        var blockerActorId = $"last-slot-blocker-{inMemory}";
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
        try
        {
            var store = RequireLocationStore(runtime);
            var peer = PeerRepository(runtime);
            var prior = await ProviderLocationRepositoryAuthorityTests.SeedExpiredPlayerAsync(
                peer,
                time,
                actorId
            );
            var targetOwner = await peer.ClaimLiveOwnerAsync(
                $"last-slot-target-{inMemory}",
                TimeSpan.FromMinutes(2)
            );
            var targetDescriptor = CreateNodeDescriptor(
                runtime.Registration,
                AcceptingNodeRid,
                typeof(AcceptingProbeEntrySpot),
                "player"
            ) with
            {
                OwnerId = targetOwner.OwnerId,
                LeaseGeneration = targetOwner.LeaseGeneration,
                Capacity = new ZLinkPlacementCapacity(
                    new ZLinkPopulationCapacity(0, 0, 1),
                    new ZLinkPopulationCapacity(0, 0, 0),
                    []
                ),
            };
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                (
                    await peer.UpdateMeshNodeAsync(
                        targetDescriptor,
                        ZLinkLocationWriteIntent.NewClaim
                    )
                ).Status
            );
            var blocker = Assert
                .IsType<ZLinkObjectReserveResult.Reserved>(
                    await peer.ReserveAsync(
                        new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.Actor,
                            blockerKey,
                            "player",
                            ReadOnlyMemory<byte>.Empty,
                            new ZLinkMeshNodeDescriptorKey("entry", AcceptingNodeRid),
                            targetDescriptor.LifecycleGeneration,
                            targetOwner,
                            ZLinkActorAuthorityPayloadCodec.Encode(
                                new ZLinkActorAuthorityPayload(
                                    ZLinkActorAuthorityState.Creating,
                                    "player",
                                    blockerActorId,
                                    $"entry:{AcceptingNodeRid}",
                                    1,
                                    ZLinkSpotKind.Entry,
                                    targetOwner.OwnerId,
                                    checked((ulong)targetOwner.LeaseGeneration),
                                    "entry",
                                    AcceptingNodeRid,
                                    targetDescriptor.LifecycleGeneration
                                )
                            ),
                            new ZLinkCapacityVector(1, 0, null)
                        )
                    )
                )
                .Reservation;
            Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await peer.CommitAsync(
                    blocker,
                    ZLinkActorAuthorityPayloadCodec.Encode(
                        new ZLinkActorAuthorityPayload(
                            ZLinkActorAuthorityState.Ready,
                            "player",
                            blockerActorId,
                            $"entry:{AcceptingNodeRid}",
                            1,
                            ZLinkSpotKind.Entry,
                            targetOwner.OwnerId,
                            checked((ulong)targetOwner.LeaseGeneration),
                            "entry",
                            AcceptingNodeRid,
                            targetDescriptor.LifecycleGeneration
                        )
                    )
                )
            );
            var remoteCreates = HandleRemoteCreatesOnAcceptingNode(node, runtime, store);
            var manager = new ZLinkActorManagerService(runtime);

            var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await manager.GetOrCreate(actorId, "player").InMesh("entry").Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
            Assert.Empty(remoteCreates);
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

            await PassReleaseWaitAsync(runtime, time);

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
            Assert.Empty(remoteCreates);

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
            Assert.Equal(actorId, Assert.Single(remoteCreates));
            Assert.Equal(targetOwner.OwnerId, (await ReadAuthorityAsync(store, key)).OwnerId);
            Assert.Empty(node.CreatedActors);
        }
        finally
        {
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
