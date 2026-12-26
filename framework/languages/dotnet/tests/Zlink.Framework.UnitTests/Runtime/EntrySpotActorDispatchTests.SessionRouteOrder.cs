using System.Collections.Concurrent;
using Systems.Zlink;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Fact]
    public async Task Spot_aggregate_route_convergence_continues_across_actors_when_command44_fails()
    {
        var node = new RouteBarrierCapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            instanceSpotType: typeof(RelocatedRoomSpot)
        );
        try
        {
            var ct = CancellationToken.None;
            var target = runtime.GetSpotNodeRuntime("entry");
            const ulong spotObjectGeneration = 17;
            const ulong spotAuthorityGeneration = 29;
            var prepared = await target.Catalog.PrepareInstanceReservedAsync(
                RelocatedRoomType,
                "room-route-order",
                spotObjectGeneration,
                spotAuthorityGeneration,
                ct,
                relocationTarget: true
            );
            var seal = Assert.IsType<ZLinkSpotRelocationSeal>(
                await prepared.Activation.TrySealRelocationAsync()
            );
            var owner = runtime.LocationLifecycle!.OwnerToken;
            var ownerLease = checked((ulong)owner.LeaseGeneration);
            var relocationId = new Guid("00000000-0000-0002-0000-000000000003");
            var handoffId = relocationId.ToString("N");
            var actorStates = new List<ZLinkActorRuntimeState>();
            var actorGenerations = new Dictionary<ZLinkActorId, ulong>();
            var published = new List<KeyValuePair<ZLinkAuthorityKey, ZLinkAuthoritySnapshot>>();

            foreach (
                var (actorId, objectGen, sourceAuth, targetAuth) in new[]
                {
                    ("actor-fail", 7UL, 11UL, 12UL),
                    ("actor-ok", 8UL, 13UL, 14UL),
                }
            )
            {
                var actorRef = new ZLinkBackendActorRef(node.RoutingId, actorId, objectGen);
                var state = runtime.GetOrCreateActorState(actorId);
                _ = await state.GetOrStartActorCreationAsync(
                    "probe",
                    failIfExists: false,
                    static () => Task.FromResult<IZLinkActor>(null!),
                    ct
                );
                state.BindNativeActorRef(actorRef);
                state.StageRelocationSessionRoute(
                    handoffId,
                    new ZLinkRemoteActorBoundSessionRoute(
                        RoutingId.From("session-owner-node"),
                        RoutingId.From($"session-{actorId}"),
                        $"token-{actorId}",
                        BindingGeneration: 4,
                        objectGen,
                        sourceAuth,
                        MeshName: "entry",
                        TargetNodeGeneration: node.LifecycleGeneration,
                        OwnerLeaseGeneration: ownerLease,
                        SessionOwnerNodeGeneration: 3,
                        AcceptedHighWater: 0,
                        SessionOwnerId: "session-owner",
                        SessionOwnerLeaseGeneration: 2
                    ),
                    ZLinkSessionRelocationContext.Create(
                        relocationId,
                        "source-owner",
                        ownerLease,
                        RoutingId.From("source-node"),
                        sourceNodeGeneration: 4,
                        "store-version"
                    )
                );
                actorStates.Add(state);
                actorGenerations.Add(state.RuntimeActorId, targetAuth);
                published.Add(
                    new(
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                        new ZLinkAuthoritySnapshot(
                            $"v-{actorId}",
                            ZLinkActorAuthorityPayloadCodec.Encode(
                                new ZLinkActorAuthorityPayload(
                                    ZLinkActorAuthorityState.Ready,
                                    "probe",
                                    actorId,
                                    "room-route-order",
                                    spotObjectGeneration,
                                    ZLinkSpotKind.User,
                                    owner.OwnerId,
                                    ownerLease,
                                    "entry",
                                    node.RoutingId,
                                    node.LifecycleGeneration
                                )
                            ),
                            objectGen,
                            targetAuth,
                            owner.OwnerId,
                            owner.LeaseGeneration,
                            new ZLinkPlacementAllocation(
                                ZLinkPlacementAllocationState.Active,
                                ZLinkPlacementObjectKind.Actor,
                                "probe",
                                new ZLinkMeshNodeDescriptorKey("entry", node.RoutingId),
                                1,
                                new ZLinkCapacityVector(0, 1, null)
                            ),
                            null,
                            DateTimeOffset.UnixEpoch
                        )
                    )
                );
            }

            using var stream = new MemoryStream();
            ZLinkRelocationEnvelopeCodec.WriteStreamRoot(
                stream,
                relocationId,
                new(
                    (byte)ZLinkPlacementObjectKind.InstanceSpot,
                    RelocatedRoomType,
                    "room-route-order",
                    spotObjectGeneration,
                    0
                ),
                0
            );
            ZLinkRelocationEnvelopeCodec.WriteStreamRecord(
                stream,
                new() { ApplicationState = new() { ParticipantId = 1 } },
                default
            );
            var encoded = stream.ToArray();
            var envelope = ZLinkRelocationEnvelopeCodec.DecodeOwned(
                encoded,
                expectedStream: (
                    (ulong)encoded.Length,
                    GeneratedRelocationCodecConformanceTests.ReferenceCrc32C(encoded)
                )
            );
            published.Add(
                new(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("room-route-order"),
                    new ZLinkAuthoritySnapshot(
                        "v-spot",
                        ReadOnlyMemory<byte>.Empty,
                        spotObjectGeneration,
                        spotAuthorityGeneration,
                        owner.OwnerId,
                        owner.LeaseGeneration,
                        new ZLinkPlacementAllocation(
                            ZLinkPlacementAllocationState.Active,
                            ZLinkPlacementObjectKind.InstanceSpot,
                            RelocatedRoomType,
                            new ZLinkMeshNodeDescriptorKey("entry", node.RoutingId),
                            1,
                            new ZLinkCapacityVector(0, 1, null)
                        ),
                        null,
                        DateTimeOffset.UnixEpoch
                    )
                )
            );

            var stage = new TargetStage(
                target,
                prepared,
                envelope,
                actorStates,
                RelocatedRoomType,
                "entry",
                RoutingId.From("source-node"),
                4,
                new ZLinkLocationOwnerToken("source-owner", owner.LeaseGeneration),
                "store-version",
                "relocation-ref",
                0,
                TimeSpan.FromMinutes(1),
                [],
                seal,
                actorGenerations,
                spotAuthorityGeneration,
                spotAuthorityGeneration,
                "entry",
                node.LifecycleGeneration,
                ownerLease,
                1
            )
            {
                SavedRecords = [],
            };
            stage.RememberAuthorityPublication(published);

            var injected = new IOException("route send failed for first actor");
            var reportedFailures = new ConcurrentQueue<Exception>();
            runtime.ErrorSink.UnhandledCallbackException += reportedFailures.Enqueue;
            node.OnRouteSessionRelocation = (_, route, _) =>
            {
                if (route.Actor.ActorId == "actor-fail")
                    return ValueTask.FromException(injected);
                return ValueTask.CompletedTask;
            };

            await runtime.ConvergeRelocationSessionRoutesAsync(stage, ct);

            Assert.Equal<string>(["actor-fail", "actor-ok"], node.RoutedActors);
            Assert.Equal(1, Volatile.Read(ref stage.SessionRoutesConverged));
            Assert.Contains(injected, reportedFailures);
            Assert.False(actorStates[1].TryGetCommittedRelocationSessionRoute(handoffId, out _));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class RouteBarrierCapturingSpotNode
        : CapturingSpotNode,
            IZLinkBackendSessionRelocationBarrier
    {
        internal List<string> RoutedActors { get; } = [];
        internal Func<
            RoutingId,
            ZLinkServiceWireCodec.SessionRelocationRouteRecord,
            CancellationToken,
            ValueTask
        >? OnRouteSessionRelocation { get; set; }

        public void SetSessionRelocationBarrierTarget(ISessionRelocationBarrierTarget target) { }

        public void CompleteSessionRelocation(Guid relocationId) { }

        public ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord> SealSessionRelocationAsync(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public ValueTask RouteSessionRelocationAsync(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
            CancellationToken cancellationToken
        )
        {
            RoutedActors.Add(route.Actor.ActorId);
            return OnRouteSessionRelocation is { } handler
                ? handler(sessionOwnerNodeRid, route, cancellationToken)
                : ValueTask.CompletedTask;
        }
    }
}
