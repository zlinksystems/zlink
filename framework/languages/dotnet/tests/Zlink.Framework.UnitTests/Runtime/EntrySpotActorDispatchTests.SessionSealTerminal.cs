using System.Security.Cryptography;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(true, false, true)]
    public async Task Early_session_seal_failure_releases_all_coordinator_terminals(
        bool cancelSourceSeal,
        bool failAbort,
        bool bindingAbsent
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var records = new ZLinkManagedMeshNode(context, "seal-terminal-records");
        using var cancellation = new CancellationTokenSource();
        var node = new EarlySealFailureNode(
            records,
            cancelSourceSeal ? cancellation : null,
            failAbort,
            bindingAbsent
        );
        IZLinkLocationRepository? authorityStore = null;
        var blobs = new SchedulerProbeRelocationStore();
        var target = new SchedulerProbeTarget(
            () => authorityStore!,
            new ZLinkProviderRelocationRepository(blobs),
            SchedulerProbePublishMode.Commit
        );
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(SourceLeaveProbeSpot),
            retireTarget: target,
            relocationStore: blobs
        );
        authorityStore = RequireLocationStore(runtime);
        try
        {
            var created = await runtime.GetOrCreateAsync<SourceLeaveProbeSpot>(
                "seal-terminal-spot"
            );
            var activation = GetSpotActivation(runtime, created.Spot.SpotId);
            var actor = RegisterProbeActor(runtime, actorRef);
            Assert.True(
                (await activation.JoinActorAsync(actor, ZLinkMessage.Empty, default)).Accepted
            );
            BindRemoteSession(actorRef);
            if (!cancelSourceSeal)
            {
                foreach (var actorId in new[] { "actor-b", "actor-c" })
                {
                    var participant = actorRef with { ActorId = actorId };
                    participant = await CreateTrackedLocalActorOwnershipAsync(
                        authorityStore!,
                        runtime.LocationLifecycle!.OwnerToken,
                        runtime.LocationLifecycle.ActorOwnership,
                        participant,
                        default
                    );
                    var other = RegisterProbeActor(runtime, participant);
                    Assert.True(
                        (
                            await activation.JoinActorAsync(other, ZLinkMessage.Empty, default)
                        ).Accepted
                    );
                    BindRemoteSession(participant);
                }
            }
            runtime.Registration.SpotNodes["entry"].SpotRelocations[
                typeof(SourceLeaveProbeSpot).FullName!
            ] = new ZLinkObjectRelocationRegistration(
                typeof(SourceLeaveProbeSpot),
                new ZLinkObjectPlacementOptions(),
                ZLinkObjectRelocationRegistration.RecreatePolicy,
                null,
                null
            );
            var descriptor = (
                await authorityStore!.ListMeshNodesAsync("entry", default, default)
            ).Items.Single(item => item.Rid == node.RoutingId);
            ZLinkSpotDrainResult result = default;
            var error = await Record.ExceptionAsync(async () =>
                result = await runtime
                    .GetSpotNodeRuntime("entry")
                    .Catalog.TryRelocateForRetireAsync(
                        new(
                            ZLinkFrameworkRelocationMode.PlannedMaintenance,
                            descriptor.ApplicationVersion
                        ),
                        ZLinkSpotRelocationPhase.Aggregates,
                        cancellation.Token
                    )
            );
            if (cancelSourceSeal && !failAbort)
                Assert.IsAssignableFrom<OperationCanceledException>(error);
            else
            {
                Assert.Null(error);
                Assert.False(result.Completed);
                Assert.Equal(!failAbort, result.SourceTerminalized);
            }
            Assert.Equal(cancelSourceSeal ? 1 : 2, node.PublishedReplies);
            Assert.Equal(0, node.TerminalCount);
            Assert.Equal(1, target.AbortCalls);
            Assert.Equal(
                bindingAbsent ? 0
                    : cancelSourceSeal ? 1
                    : 2,
                node.AbortCalls
            );
        }
        finally
        {
            await runtime.StopAsync(default);
        }

        void BindRemoteSession(ZLinkBackendActorRef reference) =>
            runtime
                .GetOrCreateActorState(reference.ActorId)
                .BindSession(
                    RoutingId.From("remote-session-owner"),
                    RoutingId.From("session-" + reference.ActorId),
                    "binding-" + reference.ActorId,
                    objectGeneration: reference.Generation,
                    authorityOwnerGeneration: 1,
                    meshName: Zlink.Framework.Runtime.Identifiers.ZLinkMeshName.FromBoundary(
                        "entry",
                        "mesh"
                    ),
                    targetNodeGeneration: 1,
                    ownerLeaseGeneration: 1,
                    bindingGeneration: 7,
                    sessionOwnerNodeGeneration: 2,
                    sessionOwnerId: "remote-session-owner",
                    sessionOwnerLeaseGeneration: 1
                );
    }

    [Fact]
    public async Task Pre_seal_failure_preserves_restored_source_in_partial_relocation()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var records = new ZLinkManagedMeshNode(context, "seal-partial-records");
        var node = new EarlySealFailureNode(records, null, failAbort: false, bindingAbsent: false);
        IZLinkLocationRepository? authorityStore = null;
        var blobs = new SchedulerProbeRelocationStore();
        var target = new SchedulerProbeTarget(
            () => authorityStore!,
            new ZLinkProviderRelocationRepository(blobs),
            SchedulerProbePublishMode.Commit
        );
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(SourceLeaveProbeSpot),
            retireTarget: target,
            relocationStore: blobs
        );
        authorityStore = RequireLocationStore(runtime);
        ZLinkSpotDrainResult spotResult;
        try
        {
            var created = await runtime.GetOrCreateAsync<SourceLeaveProbeSpot>("seal-partial-spot");
            var activation = GetSpotActivation(runtime, created.Spot.SpotId);
            var actor = RegisterProbeActor(runtime, actorRef);
            Assert.True(
                (await activation.JoinActorAsync(actor, ZLinkMessage.Empty, default)).Accepted
            );
            BindRemoteSession(actorRef);
            foreach (var actorId in new[] { "actor-b", "actor-c" })
            {
                var participant = actorRef with { ActorId = actorId };
                participant = await CreateTrackedLocalActorOwnershipAsync(
                    authorityStore!,
                    runtime.LocationLifecycle!.OwnerToken,
                    runtime.LocationLifecycle.ActorOwnership,
                    participant,
                    default
                );
                var other = RegisterProbeActor(runtime, participant);
                Assert.True(
                    (await activation.JoinActorAsync(other, ZLinkMessage.Empty, default)).Accepted
                );
                BindRemoteSession(participant);
            }
            runtime.Registration.SpotNodes["entry"].SpotRelocations[
                typeof(SourceLeaveProbeSpot).FullName!
            ] = new ZLinkObjectRelocationRegistration(
                typeof(SourceLeaveProbeSpot),
                new ZLinkObjectPlacementOptions(),
                ZLinkObjectRelocationRegistration.RecreatePolicy,
                null,
                null
            );
            var descriptor = (
                await authorityStore!.ListMeshNodesAsync("entry", default, default)
            ).Items.Single(item => item.Rid == node.RoutingId);
            spotResult = await runtime
                .GetSpotNodeRuntime("entry")
                .Catalog.TryRelocateForRetireAsync(
                    new(
                        ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        descriptor.ApplicationVersion
                    ),
                    ZLinkSpotRelocationPhase.Aggregates,
                    CancellationToken.None
                );
        }
        finally
        {
            await runtime.StopAsync(default);
        }

        Assert.False(spotResult.Completed);
        Assert.True(spotResult.SourceTerminalized);

        var reopened = false;
        var forced = false;
        var operations = new ZLinkDrainExecutionOperations(
            HasAutoConnect: false,
            HasLocationRuntime: false,
            QuiesceServingChannels: static _ => ValueTask.FromResult(true),
            MarkDraining: static _ => ValueTask.FromResult(true),
            RestoreServing: static _ => ValueTask.FromResult(true),
            SealApplicationAdmissions: static (_, _) => { },
            SealRelocatedAdmissions: static _ => { },
            PublishDrainingToPeers: static () => { },
            WaitForAcceptedOperations: static () => Task.CompletedTask,
            WaitForAcceptedActorHandoffs: static _ => Task.CompletedTask,
            DrainSpots: static (_, _, _, _) =>
                ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        true,
                        0,
                        null,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        true
                    )
                ),
            DrainRelocationWorkloads: _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        Completed: false,
                        TerminalReason: spotResult.TerminalReason
                            ?? ZLinkFrameworkRelocationReason.RelocationFailed,
                        CommittedUnitCount: 1,
                        SourceTerminalized: spotResult.SourceTerminalized,
                        CommitKnowledge: ZLinkRelocationCommitKnowledge.Committed
                    )
                ),
            DrainStreamSessions: static (_, _) => ValueTask.FromResult(true),
            FreezeOwnerWrites: static _ => ValueTask.CompletedTask,
            CleanupOwner: static _ => ValueTask.CompletedTask,
            GetRemainderCounts: static () => new ZLinkDrainRemainderCounts(0, 0, 0, 0),
            StopRuntime: static (_, _, _) => ValueTask.CompletedTask,
            ForceStopRuntime: _ =>
            {
                forced = true;
                return ValueTask.CompletedTask;
            },
            StopAutoConnect: static _ => ValueTask.CompletedTask,
            StopLocation: static _ => ValueTask.CompletedTask,
            CaptureRelocationFence: static () => new ZLinkRelocationAdmissionFence(1),
            AcquireRelocationRollback: static _ => new ZLinkRelocationRollbackLease(),
            ReopenRelocationAdmissions: (_, _) =>
            {
                reopened = true;
                return true;
            }
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions()
        );
        var execution = await executor
            .ExecuteWithProgressAsync(
                ZLinkFrameworkLifecycleIntent.Relocate,
                TimeSpan.FromSeconds(10),
                null,
                CancellationToken.None
            )
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(20));
        Assert.Equal(ZLinkDrainExecutionDisposition.ForceStop, execution.Disposition);
        Assert.Equal(ZLinkDrainForceReason.RelocationFailed, execution.ForceReason);
        Assert.Equal<ulong>(1, execution.CommittedUnitCount);
        Assert.False(reopened);
        Assert.False(forced);

        void BindRemoteSession(ZLinkBackendActorRef reference) =>
            runtime
                .GetOrCreateActorState(reference.ActorId)
                .BindSession(
                    RoutingId.From("remote-session-owner"),
                    RoutingId.From("session-" + reference.ActorId),
                    "binding-" + reference.ActorId,
                    objectGeneration: reference.Generation,
                    authorityOwnerGeneration: 1,
                    meshName: Zlink.Framework.Runtime.Identifiers.ZLinkMeshName.FromBoundary(
                        "entry",
                        "mesh"
                    ),
                    targetNodeGeneration: 1,
                    ownerLeaseGeneration: 1,
                    bindingGeneration: 7,
                    sessionOwnerNodeGeneration: 2,
                    sessionOwnerId: "remote-session-owner",
                    sessionOwnerLeaseGeneration: 1
                );
    }

    // #866, #880: the next relocation can start after command 44 was sent and before the previous
    // relocation finished with it. It must still seal the binding and carry it on.
    [Fact]
    public async Task Next_relocation_seals_the_binding_that_the_previous_one_has_not_finished()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var records = new ZLinkManagedMeshNode(context, "seal-next-records");
        var node = new EarlySealFailureNode(records, null, false, bindingAbsent: false);
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(SourceLeaveProbeSpot)
        );
        try
        {
            var created = await runtime.GetOrCreateAsync<SourceLeaveProbeSpot>("seal-next-spot");
            var activation = GetSpotActivation(runtime, created.Spot.SpotId);
            var actor = RegisterProbeActor(runtime, actorRef);
            Assert.True(
                (await activation.JoinActorAsync(actor, ZLinkMessage.Empty, default)).Accepted
            );
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var sessionOwner = RoutingId.From("remote-session-owner");
            ZLinkSessionRelocationContext Relocation() =>
                ZLinkSessionRelocationContext.Create(
                    Guid.NewGuid(),
                    "source-owner",
                    ownerLeaseGeneration: 1,
                    node.RoutingId,
                    sourceNodeGeneration: 1,
                    "store-version"
                );
            state.StageRelocationSessionRoute(
                "previous",
                new ZLinkRemoteActorBoundSessionRoute(
                    sessionOwner,
                    RoutingId.From("session"),
                    "relocated",
                    BindingGeneration: 7,
                    ObjectGeneration: actorRef.Generation,
                    AuthorityOwnerGeneration: 1,
                    MeshName: "entry",
                    TargetNodeGeneration: 1,
                    OwnerLeaseGeneration: 1,
                    SessionOwnerNodeGeneration: 2,
                    AcceptedHighWater: 0,
                    SessionOwnerId: "remote-session-owner",
                    SessionOwnerLeaseGeneration: 1
                ),
                Relocation()
            );
            state.MarkRelocationSessionAuthorityCommitted(
                "previous",
                actorRef,
                targetAuthorityOwnerGeneration: 2,
                targetMeshName: Zlink.Framework.Runtime.Identifiers.ZLinkMeshName.FromBoundary(
                    "entry",
                    "mesh"
                ),
                targetNodeGeneration: 1,
                targetOwnerLeaseGeneration: 1
            );
            _ = state.CreateRelocationSessionRoute("previous");

            var sealedRoute = await activation.SealActorBoundSessionRouteForRetireAsync(
                actorRef.ActorId,
                Relocation(),
                RoutingId.From("next-node"),
                targetNodeGeneration: 1,
                CancellationToken.None
            );

            Assert.Equal("relocated", sealedRoute.BindingToken);
            Assert.Equal(2UL, sealedRoute.AuthorityOwnerGeneration);
            var seal = Assert.Single(node.Seals);
            Assert.Equal(sessionOwner, seal.Session.SessionOwnerNodeRid);
            Assert.Equal(7UL, seal.Session.BindingGeneration);
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    private sealed class EarlySealFailureNode(
        ZLinkManagedMeshNode records,
        CancellationTokenSource? cancelSourceSeal,
        bool failAbort,
        bool bindingAbsent
    ) : CapturingSpotNode, IZLinkBackendSessionRelocationBarrier
    {
        internal int PublishedReplies { get; private set; }
        internal int AbortCalls { get; private set; }
        internal List<ZLinkServiceWireCodec.SessionRelocationSealRecord> Seals { get; } = [];
        internal int TerminalCount => records._sessionRelocationSealReplyTerminals.Count;

        public void SetSessionRelocationBarrierTarget(ISessionRelocationBarrierTarget target) { }

        public void CompleteSessionRelocation(Guid relocationId) =>
            records.CompleteSessionRelocation(relocationId);

        public ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord> SealSessionRelocationAsync(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
            TimeSpan timeout,
            CancellationToken cancellationToken
        )
        {
            if (PublishedReplies == (cancelSourceSeal is null ? 2 : 1))
                return ValueTask.FromException<ZLinkServiceWireCodec.SessionRelocationSealedRecord>(
                    new InvalidOperationException("participant refused seal")
                );
            var reply = new ZLinkServiceWireCodec.SessionRelocationSealedRecord(
                seal.RelocationId,
                seal.Coordinator,
                seal.Actor,
                seal.Session
            )
            {
                SealResult = bindingAbsent
                    ? Pb.SessionSealResult.BindingAbsent
                    : Pb.SessionSealResult.Sealed,
            };
            var terminal = new ZLinkManagedMeshNode.PendingSessionRelocationSeal(
                SHA256.HashData(ZLinkServiceWireCodec.EncodeSessionRelocationSeal(seal)),
                seal
            );
            Assert.True(terminal.TryComplete(reply));
            var key = ZLinkManagedMeshNode.PendingSessionRelocationKey.Create(
                sessionOwnerNodeRid,
                seal
            );
            // Model the remote command 43 terminal at the backend boundary;
            // production CompleteSessionRelocation owns its actual removal.
            Assert.True(records._sessionRelocationSealReplyTerminals.TryAdd(key, terminal));
            PublishedReplies++;
            lock (Seals)
                Seals.Add(seal);
            Assert.Equal(PublishedReplies, TerminalCount);
            cancelSourceSeal?.Cancel();
            return ValueTask.FromResult(reply);
        }

        public ValueTask RouteSessionRelocationAsync(
            RoutingId owner,
            ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
            CancellationToken cancellationToken
        )
        {
            AbortCalls++;
            return failAbort
                ? ValueTask.FromException(new IOException("session route abort failed"))
                : ValueTask.CompletedTask;
        }
    }

    [Fact]
    public async Task Multi_unit_relocation_settles_sibling_commit_with_authority_exhaustion()
    {
        var node = new CapturingSpotNode();
        IZLinkLocationRepository? authorityStore = null;
        var blobs = new SchedulerProbeRelocationStore();
        var siblingFailed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var commitTarget = new SchedulerProbeTarget(
            () => authorityStore!,
            new ZLinkProviderRelocationRepository(blobs),
            SchedulerProbePublishMode.Commit
        );
        var target = new SiblingAuthorityExhaustionTarget(
            commitTarget,
            failingSpotId: "multi-unit-exhaust",
            siblingFailed
        );
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            userSpotType: typeof(EmptyUserSpot),
            defaultRequestTimeout: TimeSpan.FromMilliseconds(250),
            joinTimeProvider: new ControllableTimeProvider(),
            retireTarget: target,
            relocationStore: blobs
        );
        authorityStore = RequireLocationStore(runtime);
        try
        {
            await runtime.GetOrCreateAsync<EmptyUserSpot>("multi-unit-commit");
            await runtime.GetOrCreateAsync<EmptyUserSpot>("multi-unit-exhaust");
            runtime.Registration.SpotNodes["entry"].SpotRelocations[
                typeof(EmptyUserSpot).FullName!
            ] = new ZLinkObjectRelocationRegistration(
                typeof(EmptyUserSpot),
                new ZLinkObjectPlacementOptions(),
                PolicyKind: 1,
                AdapterType: null,
                AdapterInvoker: null
            );
            var descriptor = (
                await authorityStore!.ListMeshNodesAsync("entry", default, default)
            ).Items.Single(item => item.Rid == RoutingId.From("entry-node"));
            var result = await runtime
                .GetSpotNodeRuntime("entry")
                .Catalog.TryRelocateForRetireAsync(
                    new(
                        ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        descriptor.ApplicationVersion
                    ),
                    ZLinkSpotRelocationPhase.Aggregates,
                    CancellationToken.None
                );

            Assert.False(result.Completed);
            Assert.Equal<ulong>(1, result.CommittedUnitCount);
            Assert.Equal(ZLinkRelocationCommitKnowledge.Unknown, result.CommitKnowledge);
            Assert.False(result.SourceTerminalized);
            Assert.True(result.AuthorityError);
            Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.TerminalReason);
            Assert.Equal(1, commitTarget.PublishCalls);
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    private sealed class SiblingAuthorityExhaustionTarget(
        IZLinkSpotRetireTarget commitTarget,
        string failingSpotId,
        TaskCompletionSource siblingFailed
    ) : IZLinkSpotRetireTarget
    {
        public async ValueTask<ZLinkSpotRetireReservation?> TryReserveAsync(
            ZLinkSpotRetireInventory inventory,
            ZLinkRelocationTargetSelection selection,
            CancellationToken cancellationToken
        )
        {
            if (string.Equals(inventory.SpotId, failingSpotId, StringComparison.Ordinal))
            {
                siblingFailed.TrySetResult();
                throw new ZLinkAuthorityGenerationExhaustedException(
                    "authority generation exhausted"
                );
            }
            await siblingFailed.Task.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
            return await commitTarget
                .TryReserveAsync(inventory, selection, cancellationToken)
                .ConfigureAwait(false);
        }

        public ValueTask StageAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkPreparedSpotRetireStaging relocation,
            Func<ValueTask<IReadOnlyList<ZLinkRelocationQueuedJob>>> freezeBoundary,
            Action cutoverTerminal,
            DateTimeOffset deadline,
            CancellationToken cancellationToken
        ) =>
            commitTarget.StageAsync(
                reservation,
                relocation,
                freezeBoundary,
                cutoverTerminal,
                deadline,
                cancellationToken
            );

        public ValueTask<ulong> PublishAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateRelocationPublished relocation,
            DateTimeOffset restoreDeadline,
            CancellationToken cancellationToken
        ) => commitTarget.PublishAsync(reservation, relocation, restoreDeadline, cancellationToken);

        public ValueTask AbortAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateFence? fence
        ) => commitTarget.AbortAsync(reservation, fence);

        public ValueTask RelayCommittedAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateRelocationPublished relocation,
            IReadOnlyList<ZLinkAcceptedWorkRecord> held,
            CancellationToken cancellationToken
        ) => commitTarget.RelayCommittedAsync(reservation, relocation, held, cancellationToken);
    }
}
