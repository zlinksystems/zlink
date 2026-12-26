using System.Buffers.Binary;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

// #866: every relocation path commits its relocated binding before SetLocalActorAuthority opens
// the Actor for new binds, and repeats of the finalizer do not run that commit again.
public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Spot_relocation_keeps_a_new_bind_made_after_authority_publication(
        bool withRelocatedBinding
    )
    {
        var fixture = await CreateSpotCommitOrderFixtureAsync(withRelocatedBinding);
        try
        {
            fixture.Stage.RememberAuthorityPublication(fixture.PublishedAuthorities);

            Assert.True(
                fixture.Node.TryGetLocalActorAuthority(
                    fixture.ActorRef,
                    out var openedAuthority,
                    out _
                )
            );
            Assert.Equal(fixture.TargetAuthorityOwnerGeneration, openedAuthority);
            if (withRelocatedBinding)
            {
                Assert.True(fixture.ActorState.TryGetBoundSession(out var atOpen));
                Assert.Equal("relocated", atOpen.BindingToken);
            }
            else
            {
                Assert.False(fixture.ActorState.TryGetBoundSession(out _));
            }

            BindOnCommittedTarget(
                fixture.ActorState,
                fixture.ActorRef.Generation,
                fixture.TargetAuthorityOwnerGeneration,
                fixture.OwnerLeaseGeneration,
                fixture.Node.LifecycleGeneration,
                "rebound"
            );

            await RunSpotFinalizationUntilAfterActorAdoptionAsync(fixture);

            Assert.True(fixture.ActorState.TryGetBoundSession(out var after));
            Assert.Equal("rebound", after.BindingToken);
        }
        finally
        {
            await fixture.Runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Spot_relocation_opens_the_local_authority_again_after_a_failed_open()
    {
        var fixture = await CreateSpotCommitOrderFixtureAsync(withRelocatedBinding: true);
        try
        {
            var boundAtOpen = new List<string?>();
            fixture.Node.OnSetLocalActorAuthority = (_, _) =>
            {
                boundAtOpen.Add(
                    fixture.ActorState.TryGetBoundSession(out var bound) ? bound.BindingToken : null
                );
                if (boundAtOpen.Count == 1)
                    throw new InvalidOperationException("Injected open failure.");
            };

            Assert.Throws<InvalidOperationException>(() =>
                fixture.Stage.RememberAuthorityPublication(fixture.PublishedAuthorities)
            );
            BindOnCommittedTarget(
                fixture.ActorState,
                fixture.ActorRef.Generation,
                fixture.TargetAuthorityOwnerGeneration,
                fixture.OwnerLeaseGeneration,
                fixture.Node.LifecycleGeneration,
                "rebound"
            );
            fixture.Stage.RememberAuthorityPublication(fixture.PublishedAuthorities);

            Assert.Equal(["relocated", "rebound"], boundAtOpen);
        }
        finally
        {
            await fixture.Runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Spot_relocation_without_a_binding_keeps_a_new_bind_after_retry_before_published()
    {
        var fixture = await CreateSpotCommitOrderFixtureAsync(withRelocatedBinding: false);
        try
        {
            fixture.Stage.RememberAuthorityPublication(fixture.PublishedAuthorities);

            // First finalization fails before Published is set.
            await RunSpotFinalizationUntilAfterActorAdoptionAsync(fixture);
            Assert.Equal(0, Volatile.Read(ref fixture.Stage.Published));

            // A Session binds before finalization retries.
            BindOnCommittedTarget(
                fixture.ActorState,
                fixture.ActorRef.Generation,
                fixture.TargetAuthorityOwnerGeneration,
                fixture.OwnerLeaseGeneration,
                fixture.Node.LifecycleGeneration,
                "rebound"
            );

            // Retrying finalization must not clear the new binding.
            await RunSpotFinalizationUntilAfterActorAdoptionAsync(fixture);
            Assert.Equal(0, Volatile.Read(ref fixture.Stage.Published));

            Assert.True(fixture.ActorState.TryGetBoundSession(out var after));
            Assert.Equal("rebound", after.BindingToken);
        }
        finally
        {
            await fixture.Runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Standalone_actor_relocation_commits_binding_before_opening_local_authority()
    {
        var node = new CapturingSpotNode();
        var blobs = new SynchronizedRelocationStore();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node, relocationStore: blobs);
        var assertionFailed = false;
        try
        {
            var actorState = runtime.GetOrCreateActorState(actorRef.ActorId);
            var recorded = new List<(ulong Authority, string? BoundToken)>();
            node.OnSetLocalActorAuthority = (actor, authority) =>
            {
                if (actor.ActorId == actorRef.ActorId)
                    recorded.Add(
                        (
                            authority,
                            actorState.TryGetBoundSession(out var bound) ? bound.BindingToken : null
                        )
                    );
            };

            var registration = runtime.Registration.SpotNodes["entry"];
            registration.ActorRelocations["probe"] = registration.ActorRelocations["probe"] with
            {
                PolicyKind = ZLinkObjectRelocationRegistration.RecreatePolicy,
            };
            var store = runtime.Registration.Locations.ResolveStore()!;
            var relocationStore = runtime.Registration.Locations.ResolveRelocationStore()!;
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorRef.ActorId);
            var source = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot;
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(source.Payload.Span, out var sourceActor)
            );
            var descriptor = new ZLinkMeshNodeDescriptor(
                "entry",
                node.RoutingId,
                node.LifecycleGeneration,
                1,
                "inproc://entry",
                new Dictionary<string, int>(),
                "plain",
                runtime.LocationLifecycle!.OwnerToken.OwnerId,
                runtime.LocationLifecycle.OwnerToken.LeaseGeneration,
                DateTimeOffset.UtcNow
            )
            {
                EntrySpotId = runtime.GetSpotNodeRuntime("entry").EntrySpotId,
            };
            var relocationId = Guid.NewGuid();
            var route = new ZLinkRemoteActorBoundSessionRoute(
                RoutingId.From("session-owner-node"),
                RoutingId.From("session-1"),
                "relocated",
                1,
                source.ObjectGeneration,
                source.AuthorityOwnerGeneration,
                "entry",
                sourceActor.NodeGeneration,
                sourceActor.OwnerLeaseGeneration,
                1,
                0,
                "session-owner",
                1
            );
            var identity = ZLinkCanonicalActorRelocationWriter.CreateInitial(
                ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                    source,
                    sourceActor,
                    descriptor,
                    relocationId,
                    ReadOnlyMemory<byte>.Empty,
                    [],
                    route,
                    maintenancePolicy: ZLinkObjectMaintenancePolicyKind.Recreate
                ),
                applicationVersion: 1
            );
            identity = identity with
            {
                CanonicalSourceAuthorityOwnerGeneration = source.AuthorityOwnerGeneration,
            };
            var precommit = new ZLinkStandaloneActorRelocationPrecommitCoordinator(store);
            var preparing = await precommit.BeginPreparingAsync(
                source,
                sourceActor,
                relocationId,
                applicationVersion: 1,
                CancellationToken.None
            );
            var captured = await precommit.CaptureAsync(
                preparing,
                identity,
                CancellationToken.None
            );
            var coordinator = new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                descriptor.OwnerId,
                checked((ulong)descriptor.LeaseGeneration),
                node.RoutingId,
                descriptor.LifecycleGeneration,
                source.StoreVersion
            );
            Assert.NotNull(captured.Relocation);
            var actor = new ZLinkServiceWireCodec.RelocationObjectRecord(
                1,
                "probe",
                actorRef.ActorId,
                source.ObjectGeneration,
                source.AuthorityOwnerGeneration
            );
            var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
                new ZLinkServiceWireCodec.RelocationWireId(
                    BinaryPrimitives.ReadUInt64BigEndian(relocationId.ToByteArray(bigEndian: true)),
                    BinaryPrimitives.ReadUInt64BigEndian(
                        relocationId.ToByteArray(bigEndian: true).AsSpan(8)
                    )
                ),
                1,
                coordinator,
                new ZLinkServiceWireCodec.RelocationTargetRecord(
                    node.RoutingId,
                    descriptor.LifecycleGeneration,
                    descriptor.OwnerId,
                    checked((ulong)descriptor.LeaseGeneration)
                ),
                ZLinkRelocationRole.Source,
                actor,
                node.RoutingId,
                descriptor.LifecycleGeneration,
                0,
                0,
                0,
                1,
                checked((ulong)DateTimeOffset.UtcNow.AddMinutes(5).ToUnixTimeMilliseconds())
            );
            await runtime.StandaloneActorRelocationRuntime.StageTargetAsync(
                prepare,
                identity,
                node.RoutingId,
                CancellationToken.None
            );
            Assert.True(
                runtime.StandaloneActorRelocationRuntime.MarkTargetReadySubmitted(
                    prepare,
                    node.RoutingId
                )
            );
            // CommitTargetAsync bumps AuthorityOwnerGeneration (NewOwner); IsCurrentAttempt
            // matches Prepared with the same attempt/target fence, so commit explicitly first
            // before cutover opens local authority.
            var stagedSnapshot = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot;
            var targetAuthority = new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                "probe",
                actorRef.ActorId,
                descriptor.EntrySpotId!,
                descriptor.LifecycleGeneration,
                ZLinkSpotKind.Entry,
                descriptor.OwnerId,
                checked((ulong)descriptor.LeaseGeneration),
                "entry",
                node.RoutingId,
                descriptor.LifecycleGeneration
            );
            await precommit.CommitTargetAsync(
                stagedSnapshot,
                identity,
                prepare,
                targetAuthority,
                CancellationToken.None
            );
            try
            {
                await runtime.StandaloneActorRelocationRuntime.CutoverTargetAsync(
                    new ZLinkServiceWireCodec.RelocationCutoverRecord(
                        prepare.RelocationId,
                        1,
                        coordinator,
                        ZLinkRelocationRole.Source,
                        actor,
                        0,
                        0
                    ),
                    node.RoutingId,
                    CancellationToken.None
                );
            }
            catch (ZLinkFrameworkException ex)
                when (ex.Message.Contains(
                        "does not provide framework-service-v12 session relocation",
                        StringComparison.Ordinal
                    )
                )
            {
                // CapturingSpotNode has no v12 session-relocation route transport; this throws
                // in FinishTargetStageAsync, strictly after MarkAuthorityPublished and
                // SetLocalActorAuthority.
            }

            var expectedToken = ZLinkActorBoundSessionBindingToken.Canonical(
                RoutingId.From("session-owner-node"),
                1,
                "session-owner",
                1,
                RoutingId.From("session-1"),
                1
            );
            Assert.NotEmpty(recorded);
            Assert.Equal(expectedToken, recorded[^1].BoundToken);
        }
        catch
        {
            assertionFailed = true;
            throw;
        }
        finally
        {
            try
            {
                await runtime.StopAsync(CancellationToken.None);
            }
            catch when (assertionFailed) { }
        }
    }

    private sealed record SpotCommitOrderFixture(
        ZLinkFrameworkRuntime Runtime,
        CapturingSpotNode Node,
        ZLinkActorRuntimeState ActorState,
        ZLinkBackendActorRef ActorRef,
        TargetStage Stage,
        KeyValuePair<ZLinkAuthorityKey, ZLinkAuthoritySnapshot>[] PublishedAuthorities,
        ulong TargetAuthorityOwnerGeneration,
        ulong OwnerLeaseGeneration
    );

    private async Task<SpotCommitOrderFixture> CreateSpotCommitOrderFixtureAsync(
        bool withRelocatedBinding
    )
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            instanceSpotType: typeof(RelocatedRoomSpot)
        );
        var ct = CancellationToken.None;
        var target = runtime.GetSpotNodeRuntime("entry");
        const ulong spotObjectGeneration = 17;
        const ulong spotAuthorityGeneration = 29;
        var prepared = await target.Catalog.PrepareInstanceReservedAsync(
            RelocatedRoomType,
            "room",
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
        var relocationId = new Guid("00000000-0000-0001-0000-000000000002");
        var handoffId = relocationId.ToString("N");
        var actorId = "actor-1";
        var actorObjectGeneration = 7UL;
        var sourceActorAuthority = 11UL;
        var targetActorAuthority = 12UL;
        var actorRef = new ZLinkBackendActorRef(node.RoutingId, actorId, actorObjectGeneration);
        var actorState = runtime.GetOrCreateActorState(actorId);
        _ = await actorState.GetOrStartActorCreationAsync(
            "probe",
            failIfExists: false,
            static () => Task.FromResult<IZLinkActor>(null!),
            ct
        );
        actorState.BindNativeActorRef(actorRef);
        if (withRelocatedBinding)
        {
            actorState.StageRelocationSessionRoute(
                handoffId,
                new ZLinkRemoteActorBoundSessionRoute(
                    RoutingId.From("session-owner-node"),
                    RoutingId.From("session-1"),
                    "relocated",
                    BindingGeneration: 4,
                    actorObjectGeneration,
                    sourceActorAuthority,
                    MeshName: "entry",
                    TargetNodeGeneration: 4,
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
        }

        using var stream = new MemoryStream();
        ZLinkRelocationEnvelopeCodec.WriteStreamRoot(
            stream,
            relocationId,
            new(
                (byte)ZLinkPlacementObjectKind.InstanceSpot,
                RelocatedRoomType,
                "room",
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
        var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("room");
        var actorPayload = ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                "probe",
                actorId,
                "room",
                spotObjectGeneration,
                ZLinkSpotKind.User,
                owner.OwnerId,
                ownerLease,
                "entry",
                node.RoutingId,
                node.LifecycleGeneration
            )
        );
        var actorSnapshot = new ZLinkAuthoritySnapshot(
            "v-actor",
            actorPayload,
            actorObjectGeneration,
            targetActorAuthority,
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
        );
        var spotSnapshot = new ZLinkAuthoritySnapshot(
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
        );
        var stage = new TargetStage(
            target,
            prepared,
            envelope,
            [actorState],
            RelocatedRoomType,
            "entry",
            RoutingId.From("source"),
            13,
            new("source-owner", 23),
            "store-version",
            "room-relocation",
            1,
            TimeSpan.MaxValue,
            [],
            seal,
            new Dictionary<ZLinkActorId, ulong>
            {
                [actorState.RuntimeActorId] = targetActorAuthority,
            },
            19,
            spotAuthorityGeneration,
            "entry",
            node.LifecycleGeneration,
            ownerLease,
            1
        )
        {
            SavedRecords = [],
        };
        return new SpotCommitOrderFixture(
            runtime,
            node,
            actorState,
            actorRef,
            stage,
            [new(spotKey, spotSnapshot), new(actorKey, actorSnapshot)],
            targetActorAuthority,
            ownerLease
        );
    }

    private static void BindOnCommittedTarget(
        ZLinkActorRuntimeState actorState,
        ulong objectGeneration,
        ulong targetAuthorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        ulong targetNodeGeneration,
        string token
    ) =>
        actorState.ReplaceSessionBinding(
            RoutingId.From("other-session-node"),
            RoutingId.From("new-session"),
            token,
            bindingGeneration: 1,
            objectGeneration,
            targetAuthorityOwnerGeneration,
            ZLinkMeshName.FromBoundary("entry", "meshName"),
            targetNodeGeneration,
            ownerLeaseGeneration,
            sessionOwnerNodeGeneration: 3,
            acceptedHighWater: 0
        );

    private static async Task RunSpotFinalizationUntilAfterActorAdoptionAsync(
        SpotCommitOrderFixture fixture
    )
    {
        try
        {
            await fixture
                .Runtime.PublishInboundSpotAggregateCoreAsync(fixture.Stage, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (InvalidCastException)
        {
            // CapturingSpot is not a ZLinkBackendSpotWrapper; PrepareInboundSpotAggregateCoreAsync
            // throws after the Actors are adopted.
        }
        catch (ZLinkFrameworkException ex)
            when (ex.Message.Contains(
                    "relocation authority is not published for this target",
                    StringComparison.Ordinal
                )
            )
        {
            // ValidateRelocatedReservedCoreAsync runs inside PrepareInboundSpotAggregateCoreAsync,
            // after the Actors are adopted.
        }
    }
}
