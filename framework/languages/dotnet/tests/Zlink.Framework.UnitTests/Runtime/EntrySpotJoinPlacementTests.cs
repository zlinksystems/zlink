using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EntryJoinPlacement_WaitsForExactPeerAdmissionWithinDeadline(bool expire)
    {
        await using var fixture = await EntryJoinPlacementFixture.StartAsync();
        await PublishAcceptingNodeAsync(fixture.Runtime, fixture.Store);
        AdmitAcceptingPeer(fixture.Node);
        var peer = Assert.Single(fixture.Node.AdmittedMeshPeers);
        fixture.Node.AdmittedMeshPeers[0] = peer with { LifecycleGeneration = 2 };
        await fixture.ObserveDiscoveryAsync();
        fixture.MeshScans.Reset();

        var selection = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        fixture.Node.OnMeshPeerSnapshot = () => selection.TrySetResult();
        using var cancellation = new CancellationTokenSource();
        var join = fixture.JoinAsync(cancellation.Token);
        try
        {
            Assert.Same(
                selection.Task,
                await Task.WhenAny(selection.Task, join).WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.False(join.IsCompleted);
            Assert.Equal(0, fixture.MeshScans.Count);
            Assert.Same(fixture.Source, fixture.CurrentActivation);

            if (expire)
            {
                fixture.Time.Advance(EntryJoinPlacementFixture.Deadline);
                var timeout = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => join);
                Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, timeout.Kind);
                Assert.Equal(0, fixture.MeshScans.Count);
            }
            else
            {
                fixture.Node.AdmittedMeshPeers[0] = peer;
                await fixture.ObserveDiscoveryAsync();
                var rejection = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => join);
                Assert.Equal(ZLinkFrameworkErrorKind.Rejected, rejection.Kind);
                Assert.StartsWith("Relocation is disabled for Actor type ", rejection.Message);
                Assert.Equal(1, fixture.MeshScans.Count);
            }

            Assert.Same(fixture.Source, fixture.CurrentActivation);
        }
        finally
        {
            cancellation.Cancel();
        }
    }

    [Fact]
    public async Task EntryJoinPlacement_NoCandidateRefreshesOnceBeforeUnavailable()
    {
        await using var fixture = await EntryJoinPlacementFixture.StartAsync();
        var unavailable = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            fixture.JoinAsync()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, unavailable.Kind);
        Assert.Equal(1, fixture.MeshScans.Count);
        Assert.Same(fixture.Source, fixture.CurrentActivation);
    }

    [Fact]
    public async Task EntryJoinPlacement_SelectsCandidatePublishedSinceLastObservation()
    {
        await using var fixture = await EntryJoinPlacementFixture.StartAsync();
        await fixture.SetLocalPlacementWeightAsync(1);
        fixture.MeshScans.Reset();

        var accepted = Assert.IsType<ZLinkActorJoinResult.Accepted>(await fixture.JoinAsync());

        Assert.Equal(fixture.Node.RoutingId, accepted.Actor.NodeRid);
        Assert.Equal(1, fixture.MeshScans.Count);
        Assert.Null(fixture.CurrentActivation);

        await using var source = await fixture.ReattachAsync();
        var second = Assert.IsType<ZLinkActorJoinResult.Accepted>(await fixture.JoinAsync());
        Assert.Equal(fixture.Node.RoutingId, second.Actor.NodeRid);
        Assert.Equal(1, fixture.MeshScans.Count);
    }

    [Fact]
    public async Task EntryJoinPlacement_MissingSourceNodeThrowsNotFound()
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            entrySpotType: typeof(AcceptingProbeEntrySpot)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            await using var source = await AttachActorToUserSpotAsync(runtime, actor);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var missingNode = RoutingId.From("missing-source-node");
            state.BindNativeActorRef(actorRef with { NodeRid = missingNode });

            var exception = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.JoinActorEntrySpotAsync(actor, ZLinkMessage.Empty, null)
            );

            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, exception.Kind);
            Assert.Contains(missingNode.ToString(), exception.Message);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void ActorEntryJoinCandidate_RequiresAnEntrySpotThatAcceptsTheActorType()
    {
        // Membership §4 applies the Entry acceptance requirement to target
        // selection for Entry Spot Join as well as new Actor placement.
        var framework = new ZLinkFrameworkRegistration();
        var descriptor = CreateNodeDescriptor(
            framework,
            AcceptingNodeRid,
            entrySpotType: typeof(ProbeEntrySpot)
        );

        Assert.False(
            ZLinkStoreLocationResolvers.HasPlacementCapacity(
                descriptor,
                ZLinkPlacementObjectKind.Actor,
                "probe"
            )
        );
    }

    [Theory]
    [InlineData("entry-not-accepted", true)]
    [InlineData("entry-not-accepted", false)]
    [InlineData("not-serving", true)]
    [InlineData("wrong-type", true)]
    [InlineData("wrong-kind", true)]
    [InlineData("client-role", true)]
    [InlineData("no-entry", true)]
    [InlineData("zero-weight", true)]
    [InlineData("active-full", true)]
    [InlineData("pending-full", true)]
    [InlineData("empty", true)]
    [InlineData("expired-owner", true)]
    public async Task EntryJoinSelection_NoEligibleTargetIsUnavailableAndPreservesMembership(
        string excludedCondition,
        bool inUserSpot
    )
    {
        var node = new CapturingSpotNode();
        var time = new ManualTimeProvider();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            locationTimeProvider: time,
            entrySpotType: typeof(AcceptingProbeEntrySpot),
            userSpotType: typeof(EntryReturnSourceSpot)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            if (inUserSpot)
            {
                var created = await runtime.CreateAsync<EntryReturnSourceSpot>();
                var source = Assert.Single(
                    runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                    spot => spot.SpotId == created.Spot.SpotId
                );
                await source.JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None);
            }
            var store = RequireLocationStore(runtime);
            var local = await ReadLocalEntryDescriptorAsync(store, node.RoutingId);
            if (excludedCondition == "active-full")
                Assert.Equal(1, local.Capacity.Actors.Active);

            if (excludedCondition == "empty")
            {
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    await store.RemoveMeshNodeAsync(
                        new(local.MeshName, local.Rid),
                        new(local.OwnerId, local.LeaseGeneration)
                    )
                );
            }
            else
            {
                var capability = Assert.Single(
                    local.ObjectCapabilities,
                    capability => capability.ObjectKind == ZLinkPlacementObjectKind.Actor
                );
                var updated = excludedCondition switch
                {
                    "entry-not-accepted" => local with
                    {
                        ObjectCapabilities = [capability with { EntryAccepted = false }],
                    },
                    "not-serving" => local with { State = ZLinkFrameworkRuntimeState.Draining },
                    "wrong-type" => local with
                    {
                        ObjectCapabilities = [capability with { StableType = "other" }],
                    },
                    "wrong-kind" => local with
                    {
                        ObjectCapabilities =
                        [
                            capability with
                            {
                                ObjectKind = ZLinkPlacementObjectKind.UserSpot,
                            },
                        ],
                    },
                    "client-role" => local with { ObjectRole = ZLinkMeshNodeObjectRole.Client },
                    "no-entry" => local with { EntrySpotId = null },
                    "expired-owner" or "zero-weight" => local with { PlacementWeight = 0 },
                    "active-full" or "pending-full" => local with
                    {
                        Capacity = local.Capacity with
                        {
                            Actors = local.Capacity.Actors with
                            {
                                Limit = excludedCondition == "active-full" ? 1 : 2,
                            },
                        },
                    },
                    _ => throw new ArgumentOutOfRangeException(nameof(excludedCondition)),
                };
                await RenewEntryDescriptorAsync(store, updated);

                if (excludedCondition == "pending-full")
                {
                    const string pending = "pending-entry-actor";
                    byte[] payload = [1];
                    Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                        await store.ReserveAsync(
                            new(
                                ZLinkPlacementObjectKind.Actor,
                                ZLinkActorAuthorityPayloadCodec.AuthorityKey(pending),
                                "probe",
                                $"inline:{pending}",
                                System.Security.Cryptography.SHA256.HashData(payload),
                                payload.Length,
                                new(local.MeshName, local.Rid),
                                local.LifecycleGeneration,
                                new(local.OwnerId, local.LeaseGeneration),
                                payload,
                                new(1, 0, null)
                            )
                        )
                    );
                }
            }
            if (excludedCondition == "expired-owner")
            {
                var owner = await store.ClaimLiveOwnerAsync(
                    "expired-entry-owner",
                    TimeSpan.FromSeconds(1)
                );
                var descriptor = CreateNodeDescriptor(
                    runtime.Registration,
                    AcceptingNodeRid,
                    typeof(AcceptingProbeEntrySpot)
                ) with
                {
                    OwnerId = owner.OwnerId,
                    LeaseGeneration = owner.LeaseGeneration,
                };
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    (
                        await store.UpdateMeshNodeAsync(
                            descriptor,
                            ZLinkLocationWriteIntent.NewClaim
                        )
                    ).Status
                );
                time.Advance(TimeSpan.FromSeconds(2));
                Assert.Contains(
                    (await store.ListMeshNodesAsync("entry", new ZLinkPageRequest(100))).Items,
                    candidate => candidate.Rid == AcceptingNodeRid
                );
            }
            await ObserveEntryDiscoveryAsync(runtime);
            var previous = state.LiveActivation;
            var native = state.NativeActorRef;
            if (inUserSpot)
            {
                var exception = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await runtime.JoinActorEntrySpotAsync(actor, ZLinkMessage.Empty, null)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, exception.Kind);
            }
            else
            {
                // An Actor already in Entry has the separate no-op contract (§4).
                Assert.IsType<ZLinkActorJoinResult.Accepted>(
                    await runtime.JoinActorEntrySpotAsync(actor, ZLinkMessage.Empty, null)
                );
            }
            Assert.Same(previous, state.LiveActivation);
            Assert.Equal(native, state.NativeActorRef);
            Assert.Equal(0, node.NodeRequestAttempts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(true, 2, 6)]
    [InlineData(false, 8, 0)]
    public async Task EntryJoinSelection_CurrentNodeHasNoPriorityAndUsesRelativeWeights(
        bool remoteAcceptsActor,
        int expectedLocal,
        int expectedRemote
    )
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(AcceptingProbeEntrySpot),
            userSpotType: typeof(EntryReturnSourceSpot)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var native = state.NativeActorRef;
            var created = await runtime.CreateAsync<EntryReturnSourceSpot>();
            var source = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                spot => spot.SpotId == created.Spot.SpotId
            );
            var store = RequireLocationStore(runtime);
            var local = await ReadLocalEntryDescriptorAsync(store, node.RoutingId);
            await RenewEntryDescriptorAsync(store, local with { PlacementWeight = 1 });
            var remote = await PublishAcceptingNodeAsync(runtime, store);
            var remoteCapability = Assert.Single(remote.ObjectCapabilities);
            await RenewEntryDescriptorAsync(
                store,
                remote with
                {
                    PlacementWeight = 3,
                    ObjectCapabilities =
                    [
                        remoteCapability with
                        {
                            EntryAccepted = remoteAcceptsActor,
                        },
                    ],
                }
            );
            AdmitAcceptingPeer(node);
            await ObserveEntryDiscoveryAsync(runtime);
            runtime.Registration.SpotNodes["entry"].ActorRelocations.Clear();
            var localSelections = 0;
            var remoteSelections = 0;
            for (var index = 0; index < 8; index++)
            {
                if (state.LiveActivation is null)
                    await source.JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None);
                try
                {
                    var result = await runtime.JoinActorEntrySpotAsync(
                        actor,
                        ZLinkMessage.Empty,
                        null
                    );
                    Assert.IsType<ZLinkActorJoinResult.Accepted>(result);
                    Assert.Null(state.LiveActivation);
                    localSelections++;
                }
                catch (ZLinkFrameworkException exception)
                {
                    // This fixture disables relocation. Selecting the remote node must
                    // reach that policy rejection without changing the source Actor.
                    Assert.Equal(ZLinkFrameworkErrorKind.Rejected, exception.Kind);
                    Assert.Contains("relocation policy", exception.Message);
                    Assert.Same(source, state.LiveActivation);
                    remoteSelections++;
                }
                Assert.Equal(native, state.NativeActorRef);
            }
            Assert.Equal(expectedLocal, localSelections);
            Assert.Equal(expectedRemote, remoteSelections);
            Assert.Equal(0, node.NodeRequestAttempts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntryJoinSelection_TargetRejectPreservesSourceWithoutSelectingAgain()
    {
        var replies = 0;
        CanonicalJoinSpotNode node = null!;
        node = new CanonicalJoinSpotNode
        {
            CanonicalActorJoinHandler = (callback, _) =>
            {
                replies++;
                callback(
                    new ZLinkBackendActorJoinResult(
                        RequestResult.Ok,
                        1,
                        node.CanonicalRequest.Actor with
                        {
                            NodeRid = AcceptingNodeRid,
                        },
                        node.CanonicalRequest.TargetSpotId,
                        0,
                        0,
                        JoinedSpotGeneration: node.CanonicalRequest.TargetSpotGeneration
                    ),
                    Array.Empty<Message>()
                );
            },
        };
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(AcceptingProbeEntrySpot),
            userSpotType: typeof(EntryReturnSourceSpot),
            actorRelocationEnabled: true
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var native = state.NativeActorRef;
            var created = await runtime.CreateAsync<EntryReturnSourceSpot>();
            var source = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                spot => spot.SpotId == created.Spot.SpotId
            );
            await source.JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None);
            var store = RequireLocationStore(runtime);
            var local = await ReadLocalEntryDescriptorAsync(store, node.RoutingId);
            await RenewEntryDescriptorAsync(store, local with { PlacementWeight = 0 });
            await PublishAcceptingNodeAsync(runtime, store);
            AdmitAcceptingPeer(node);
            await ObserveEntryDiscoveryAsync(runtime);
            var previous = state.LiveActivation;
            var result = await runtime.JoinActorEntrySpotAsync(actor, ZLinkMessage.Empty, null);

            Assert.IsType<ZLinkActorJoinResult.Rejected>(result);
            Assert.Equal(1, replies);
            Assert.Equal(native, state.NativeActorRef);
            Assert.Same(previous, state.LiveActivation);
            Assert.Empty(node.DestroyedActors);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<ZLinkMeshNodeDescriptor> ReadLocalEntryDescriptorAsync(
        IZLinkLocationRepository store,
        RoutingId localRid
    ) =>
        Assert.Single(
            (await store.ListMeshNodesAsync("entry", new ZLinkPageRequest(100))).Items,
            descriptor => descriptor.Rid == localRid
        );

    private static async Task RenewEntryDescriptorAsync(
        IZLinkLocationRepository store,
        ZLinkMeshNodeDescriptor descriptor
    )
    {
        var result = await store.UpdateMeshNodeAsync(
            descriptor with
            {
                DescriptorRevision = checked(descriptor.DescriptorRevision + 1),
            },
            ZLinkLocationWriteIntent.Renew
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, result.Status);
    }

    private static async Task ObserveEntryDiscoveryAsync(ZLinkFrameworkRuntime runtime) =>
        await runtime
            .Services.GetRequiredService<ZLinkStoreLocationResolvers>()
            .ListLiveMeshNodesAsync("entry");

    private sealed class EntryJoinPlacementFixture(
        CapturingSpotNode node,
        ZLinkFrameworkRuntime runtime,
        ControllableTimeProvider time,
        EntryJoinMeshScanCounter meshScans,
        IZLinkActor actor,
        ZLinkUserSpotActivation source
    ) : IAsyncDisposable
    {
        internal static readonly TimeSpan Deadline = TimeSpan.FromSeconds(3);

        internal CapturingSpotNode Node => node;
        internal ZLinkFrameworkRuntime Runtime => runtime;
        internal ControllableTimeProvider Time => time;
        internal EntryJoinMeshScanCounter MeshScans => meshScans;
        internal ZLinkUserSpotActivation Source => source;
        internal ZLinkSpotActivation? CurrentActivation =>
            runtime.GetOrCreateActorState(actor.Context.ActorId).LiveActivation;
        internal IZLinkLocationRepository Store => RequireLocationStore(runtime);

        internal static async Task<EntryJoinPlacementFixture> StartAsync()
        {
            var node = new CapturingSpotNode();
            var time = new ControllableTimeProvider();
            EntryJoinMeshScanCounter scans = null!;
            var (runtime, actorRef) = await CreateStartedRuntimeAsync(
                node,
                entrySpotType: typeof(AcceptingProbeEntrySpot),
                joinTimeProvider: time,
                locationStoreWrapper: inner => scans = new(inner)
            );
            try
            {
                var actor = RegisterProbeActor(runtime, actorRef);
                var source = await AttachActorToUserSpotAsync(runtime, actor);
                var fixture = new EntryJoinPlacementFixture(
                    node,
                    runtime,
                    time,
                    scans,
                    actor,
                    source
                );
                await fixture.SetLocalPlacementWeightAsync(0);
                await fixture.ObserveDiscoveryAsync();
                scans.Reset();
                return fixture;
            }
            catch
            {
                await runtime.StopAsync(CancellationToken.None);
                throw;
            }
        }

        internal ValueTask<ZLinkUserSpotActivation> ReattachAsync() =>
            AttachActorToUserSpotAsync(runtime, actor);

        internal Task<ZLinkActorJoinResult> JoinAsync(
            CancellationToken cancellationToken = default
        ) =>
            runtime
                .JoinActorEntrySpotAsync(
                    actor,
                    ZLinkMessage.Empty,
                    null,
                    cancellationToken,
                    time.GetUtcNow() + Deadline
                )
                .AsTask();

        internal async Task SetLocalPlacementWeightAsync(int weight)
        {
            var local = await ReadLocalEntryDescriptorAsync(Store, node.RoutingId);
            await RenewEntryDescriptorAsync(Store, local with { PlacementWeight = weight });
        }

        internal Task ObserveDiscoveryAsync() => ObserveEntryDiscoveryAsync(runtime);

        public async ValueTask DisposeAsync()
        {
            await source.DisposeAsync();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class EntryJoinMeshScanCounter(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private int _count;
        internal int Count => Volatile.Read(ref _count);

        internal void Reset() => Interlocked.Exchange(ref _count, 0);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (request.Prefix == ZLinkProviderLocationRepository.MeshPrefix("entry"))
                Interlocked.Increment(ref _count);
            return inner.ScanAsync(request, cancellationToken);
        }
    }
}
