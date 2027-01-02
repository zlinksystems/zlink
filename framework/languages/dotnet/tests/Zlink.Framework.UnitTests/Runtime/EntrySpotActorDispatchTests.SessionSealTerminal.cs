using System.Security.Cryptography;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Zlink.Framework.Tests.Common;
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
        var target = new SchedulerProbeTarget(
            () => authorityStore!,
            SchedulerProbePublishMode.Commit
        );
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(SourceLeaveProbeSpot),
            retireTarget: target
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
        var target = new SchedulerProbeTarget(
            () => authorityStore!,
            SchedulerProbePublishMode.Commit
        );
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(SourceLeaveProbeSpot),
            retireTarget: target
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
        Assert.Equal(ZLinkDrainExecutionDisposition.RelocationError, execution.Disposition);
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
        var siblingFailed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var commitTarget = new SchedulerProbeTarget(
            () => authorityStore!,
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
            retireTarget: target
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

    [Fact]
    public async Task Two_spots_unknown_commit_and_cancellation_preserve_error_without_restore()
    {
        var node = new CapturingSpotNode();
        IZLinkLocationRepository? authorityStore = null;
        using var cancellation = new CancellationTokenSource();
        var unknownDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var unknownTarget = new SchedulerProbeTarget(
            () => authorityStore!,
            SchedulerProbePublishMode.Unknown
        );
        var target = new SiblingUnknownAndCancelTarget(
            unknownTarget,
            unknownSpotId: "spot-unknown",
            cancelSpotId: "spot-cancel",
            unknownDone,
            cancellation
        );
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            userSpotType: typeof(EmptyUserSpot),
            defaultRequestTimeout: TimeSpan.FromMilliseconds(250),
            joinTimeProvider: new ControllableTimeProvider(),
            retireTarget: target
        );
        authorityStore = RequireLocationStore(runtime);
        try
        {
            await runtime.GetOrCreateAsync<EmptyUserSpot>("spot-unknown");
            await runtime.GetOrCreateAsync<EmptyUserSpot>("spot-cancel");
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
                    cancellation.Token
                );

            Assert.False(result.Completed);
            Assert.Equal<ulong>(0, result.CommittedUnitCount);
            Assert.Equal(ZLinkRelocationCommitKnowledge.Unknown, result.CommitKnowledge);
            Assert.False(result.SourceTerminalized);
            Assert.False(result.AuthorityError);
            Assert.True(result.HasNonCancelUnknownCommit);
            Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.TerminalReason);
            Assert.Equal(1, unknownTarget.PublishCalls);

            await AssertRelocationEndsInErrorWithoutRestoreAsync(
                new ZLinkRelocationWorkloadDrainResult(
                    result.Completed,
                    result.TerminalReason,
                    result.CommittedUnitCount,
                    result.SourceTerminalized,
                    result.CommitKnowledge,
                    result.AuthorityError,
                    result.HasNonCancelUnknownCommit
                )
            );
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    [Fact]
    public async Task Two_actors_unknown_commit_and_cancellation_preserve_error_without_restore()
    {
        var node = new CapturingSpotNode();
        var actorADone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var cancellation = new CancellationTokenSource();
        const string actorBKey = "authority\0actor\0actor-b";
        var actorAAuthorityKey = ZLinkAuthorityKeyCodec.EncodeActor("actor-a");
        InterceptingActorAuthorityStore? storeWrapper = null;
        ZLinkMeshNodeDescriptor? targetDescriptor = null;
        var (runtime, actorARef) = await CreateStartedRuntimeAsync(
            node,
            actorRelocationEnabled: true,
            locationStoreWrapper: inner =>
            {
                storeWrapper = new InterceptingActorAuthorityStore(inner);
                return storeWrapper;
            },
            meshResolverWrapper: inner => new SingleTargetMeshResolver(
                inner,
                () => targetDescriptor
            )
        );
        try
        {
            var authorityStore = RequireLocationStore(runtime);
            var actorBRef = await CreateTrackedLocalActorOwnershipAsync(
                authorityStore,
                runtime.LocationLifecycle!.OwnerToken,
                runtime.LocationLifecycle.ActorOwnership,
                actorARef with
                {
                    ActorId = "actor-b",
                },
                CancellationToken.None
            );
            _ = RegisterProbeActor(runtime, actorARef);
            _ = RegisterProbeActor(runtime, actorBRef);
            var sourceDescriptor = (
                await authorityStore.ListMeshNodesAsync("entry", default, default)
            ).Items.Single(item => item.Rid == node.RoutingId);
            targetDescriptor = CreateActorTargetDescriptor(sourceDescriptor);
            AdmitTargetPeer(node, targetDescriptor);
            var runtimeRepository = Assert.IsType<ZLinkProviderLocationRepository>(
                runtime.Registration.Locations.ResolveStore()
            );
            var previousObserved = runtimeRepository.AuthorityObservedAsync;
            runtimeRepository.AuthorityObservedAsync = async (key, version) =>
            {
                if (key == actorAAuthorityKey)
                {
                    actorADone.TrySetResult();
                    throw new InvalidOperationException("actor authority result is unknown");
                }
                if (previousObserved is not null)
                    await previousObserved(key, version).ConfigureAwait(false);
            };
            storeWrapper!.OnRead = async (key, ct) =>
            {
                if (key.Value == actorBKey)
                {
                    await actorADone.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    cancellation.Cancel();
                    ct.ThrowIfCancellationRequested();
                }
                return null;
            };

            var workloads = await ExecuteWithShellCommitsAsync(runtime, 0, cancellation.Token);

            Assert.False(workloads.Completed);
            Assert.False(workloads.AuthorityError);
            Assert.Equal<ulong>(0, workloads.CommittedUnitCount);
            Assert.Equal(ZLinkRelocationCommitKnowledge.Unknown, workloads.CommitKnowledge);
            Assert.False(workloads.SourceTerminalized);
            Assert.True(workloads.HasNonCancelUnknownCommit);
            Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, workloads.TerminalReason);

            await AssertRelocationEndsInErrorWithoutRestoreAsync(workloads);
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    [Fact]
    public async Task Two_meshes_unknown_commit_and_cancellation_preserve_error_without_restore()
    {
        const string locationOwnerId = "multi-mesh-drain-owner";
        var locationTime = new ManualTimeProvider();
        var locationProvider = new ZLinkInMemoryLocationStore(locationTime);
        var locationOptions = new ZLinkLocationOptions
        {
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(1),
        };
        var locationStore = new ZLinkProviderLocationRepository(
            locationProvider,
            locationTime,
            locationOptions.OwnerLeaseFencingMargin * 3
        );
        var runtimeLocationStore = new ZLinkProviderLocationRepository(
            locationProvider,
            locationTime
        );
        await locationStore.ClaimLiveOwnerAsync(locationOwnerId, TimeSpan.FromMinutes(5));
        var leaseTracker = new ZLinkOwnerLeaseTracker(
            runtimeLocationStore,
            locationOptions,
            locationTime
        );
        var locationResolvers = new ZLinkStoreLocationResolvers(
            runtimeLocationStore,
            leaseTracker,
            options: locationOptions
        );
        var locationRuntime = new ZLinkLocationRuntime(
            locationOptions,
            runtimeLocationStore,
            locationTime
        );
        _locationResources.Push(locationRuntime);
        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var locationLifecycle = new ZLinkLocationLifecycle(locationRuntime, locationResolvers);
        _locationResources.Push(locationLifecycle);
        using var cancellation = new CancellationTokenSource();
        var unknownDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var unknownTarget = new SchedulerProbeTarget(
            () => locationStore,
            SchedulerProbePublishMode.Unknown
        );
        var target = new SiblingUnknownAndCancelTarget(
            unknownTarget,
            unknownSpotId: "mesh-a-unknown",
            cancelSpotId: "mesh-b-cancel",
            unknownDone,
            cancellation
        );
        var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(locationTime)
            .AddSingleton<IZLinkAutoConnectTopologyQuery>(KnownRouteMeshTopology.Instance)
            .AddSingleton(locationRuntime)
            .AddSingleton(locationLifecycle)
            .AddSingleton(leaseTracker)
            .AddSingleton(locationResolvers)
            .AddSingleton<IZLinkMeshNodeLocationResolver>(locationResolvers)
            .AddSingleton(
                new ZLinkLocationAddressResolvers(locationResolvers, new ZLinkSpotHandleRegistry())
            )
            .AddSingleton<IZLinkSpotRetireTarget>(target)
            .BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            TimeProvider = locationTime,
            DefaultRequestTimeout = TimeSpan.FromMilliseconds(250),
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.Locations.StoreInstance = locationProvider;
        registration.Locations._repository = runtimeLocationStore;
        var nodes = new Dictionary<string, (CapturingSpotNode Node, RoutingId Rid)>(
            StringComparer.Ordinal
        );
        foreach (var (meshName, ridText) in new[] { ("mesh-a", "node-a"), ("mesh-b", "node-b") })
        {
            var node = new CapturingSpotNode();
            var rid = RoutingId.From(ridText);
            nodes[meshName] = (node, rid);
            var spotNode = new ZLinkSpotNodeRegistration
            {
                SpotNodeName = meshName,
                RoutingId = rid,
                EntrySpotType = typeof(ProbeEntrySpot),
                Router = new ZLinkSpotRouterCapabilityRegistration
                {
                    BindEndpoint = $"inproc://{meshName}",
                    AcquisitionMode = ZLinkPeerAcquisitionMode.AutoConnect,
                },
                ObjectRole = ZLinkMeshNodeObjectRole.Server,
                ObjectRoleSelected = true,
            };
            spotNode.SpotFactories.Add(typeof(EmptyUserSpot));
            spotNode.UserSpotFactoryOptions[typeof(EmptyUserSpot)] =
                new ZLinkUserSpotFactoryConfiguration();
            spotNode.SpotRelocations[typeof(EmptyUserSpot).FullName!] =
                new ZLinkObjectRelocationRegistration(
                    typeof(EmptyUserSpot),
                    new ZLinkObjectPlacementOptions(),
                    PolicyKind: 1,
                    AdapterType: null,
                    AdapterInvoker: null
                );
            registration.SpotNodes[meshName] = spotNode;
        }
        registration.ActorCatalog.Build(registration.SpotNodes.Values);
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new MultiMeshBackendAdapterFactory(
                nodes.ToDictionary(static pair => pair.Key, static pair => pair.Value.Node)
            ),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        foreach (var (meshName, entry) in nodes)
        {
            var rid = entry.Rid;
            entry.Node.ActorPacketRuntime = runtime;
            entry.Node.NodeDisposeHandler = async () =>
                _ = await locationLifecycle
                    .RemoveMeshNodeDescriptorAsync(new ZLinkMeshNodeDescriptorKey(meshName, rid))
                    .ConfigureAwait(false);
        }
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var sharedRid = RoutingId.From("shared-fixed-mesh-node");
            nodes["mesh-a"].Node.SetRoutingId(sharedRid);
            nodes["mesh-b"].Node.SetRoutingId(sharedRid);
            var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
            var firstMeshNode = state.FindSpotNodeByRoutingId("mesh-a", sharedRid);
            var secondMeshNode = state.FindSpotNodeByRoutingId("mesh-b", sharedRid);
            Assert.Same(runtime.GetSpotNodeRuntime("mesh-a"), firstMeshNode);
            Assert.Same(runtime.GetSpotNodeRuntime("mesh-b"), secondMeshNode);
            Assert.NotSame(firstMeshNode, secondMeshNode);
            Assert.NotNull(firstMeshNode!.EntrySpotActivation);
            Assert.NotNull(secondMeshNode!.EntrySpotActivation);
            Assert.NotSame(firstMeshNode.EntrySpotActivation, secondMeshNode.EntrySpotActivation);
            nodes["mesh-a"].Node.SetRoutingId(nodes["mesh-a"].Rid);
            nodes["mesh-b"].Node.SetRoutingId(nodes["mesh-b"].Rid);

            foreach (var (meshName, entry) in nodes)
            {
                var descriptor = (
                    await locationStore.ListMeshNodesAsync(meshName, default, default)
                ).Items.Single(item => item.Rid == entry.Rid);
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    (
                        await locationRuntime.WriteDescriptorAsync(
                            descriptor with
                            {
                                DescriptorRevision = checked(descriptor.DescriptorRevision + 1),
                                State = ZLinkFrameworkRuntimeState.Serving,
                            },
                            ZLinkLocationWriteIntent.Renew
                        )
                    ).Status
                );
                var mesh = meshName;
                var rid = entry.Rid;
                entry.Node.BeforeGetOrCreateSpot = spotId =>
                    PublishMeshLocalSpotAuthorityAsync(
                            locationStore,
                            locationRuntime.OwnerToken,
                            typeof(EmptyUserSpot).FullName!,
                            spotId,
                            mesh,
                            rid
                        )
                        .AsTask()
                        .GetAwaiter()
                        .GetResult();
            }

            await runtime
                .GetSpotNodeRuntime("mesh-a")
                .GetOrCreateAsync(
                    typeof(EmptyUserSpot),
                    "mesh-a-unknown",
                    ZLinkMessage.Empty,
                    CancellationToken.None
                );
            await runtime
                .GetSpotNodeRuntime("mesh-b")
                .GetOrCreateAsync(
                    typeof(EmptyUserSpot),
                    "mesh-b-cancel",
                    ZLinkMessage.Empty,
                    CancellationToken.None
                );

            var result = await runtime.TryDrainSpotsAsync(
                relocate: true,
                hostShutdown: false,
                DateTimeOffset.UtcNow.AddSeconds(5),
                cancellation.Token
            );

            Assert.False(result.Completed);
            Assert.Equal<ulong>(0, result.CommittedUnitCount);
            Assert.Equal(ZLinkRelocationCommitKnowledge.Unknown, result.CommitKnowledge);
            Assert.False(result.SourceTerminalized);
            Assert.False(result.AuthorityError);
            Assert.True(result.HasNonCancelUnknownCommit);
            Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.TerminalReason);
            Assert.Equal(1, unknownTarget.PublishCalls);

            await AssertRelocationEndsInErrorWithoutRestoreAsync(
                new ZLinkRelocationWorkloadDrainResult(
                    result.Completed,
                    result.TerminalReason,
                    result.CommittedUnitCount,
                    result.SourceTerminalized,
                    result.CommitKnowledge,
                    result.AuthorityError,
                    result.HasNonCancelUnknownCommit
                )
            );
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    private sealed class SiblingUnknownAndCancelTarget(
        IZLinkSpotRetireTarget unknownTarget,
        string unknownSpotId,
        string cancelSpotId,
        TaskCompletionSource unknownDone,
        CancellationTokenSource cancellation
    ) : IZLinkSpotRetireTarget
    {
        public async ValueTask<ZLinkSpotRetireReservation?> TryReserveAsync(
            ZLinkSpotRetireInventory inventory,
            ZLinkRelocationTargetSelection selection,
            CancellationToken cancellationToken
        )
        {
            if (string.Equals(inventory.SpotId, cancelSpotId, StringComparison.Ordinal))
            {
                await unknownDone.Task.WaitAsync(TimeSpan.FromSeconds(5));
                cancellation.Cancel();
                cancellationToken.ThrowIfCancellationRequested();
            }
            return await unknownTarget
                .TryReserveAsync(inventory, selection, cancellationToken)
                .ConfigureAwait(false);
        }

        public async ValueTask StageAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkPreparedSpotRetireStaging relocation,
            Func<ValueTask<IReadOnlyList<ZLinkRelocationQueuedJob>>> freezeBoundary,
            Action cutoverTerminal,
            DateTimeOffset deadline,
            CancellationToken cancellationToken
        )
        {
            await unknownTarget
                .StageAsync(
                    reservation,
                    relocation,
                    freezeBoundary,
                    cutoverTerminal,
                    deadline,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        public async ValueTask<ulong> PublishAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateRelocationPublished relocation,
            DateTimeOffset restoreDeadline,
            CancellationToken cancellationToken
        )
        {
            try
            {
                return await unknownTarget
                    .PublishAsync(reservation, relocation, restoreDeadline, cancellationToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                if (
                    string.Equals(
                        reservation.Inventory.SpotId,
                        unknownSpotId,
                        StringComparison.Ordinal
                    )
                )
                    unknownDone.TrySetResult();
            }
        }

        public ValueTask AbortAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateFence? fence
        ) => unknownTarget.AbortAsync(reservation, fence);

        public ValueTask RelayCommittedAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateRelocationPublished relocation,
            IReadOnlyList<ZLinkAcceptedWorkRecord> held,
            CancellationToken cancellationToken
        ) => unknownTarget.RelayCommittedAsync(reservation, relocation, held, cancellationToken);
    }

    private sealed class MultiMeshBackendAdapterFactory(
        IReadOnlyDictionary<string, CapturingSpotNode> nodes
    ) : IZLinkBackendAdapterFactory
    {
        public IZLinkBackendRuntimeContext CreateRuntimeContext() =>
            new MultiMeshBackendRuntimeContext(nodes);

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() =>
            throw new NotSupportedException();
    }

    private sealed class MultiMeshBackendRuntimeContext(
        IReadOnlyDictionary<string, CapturingSpotNode> nodes
    ) : IZLinkBackendRuntimeContext
    {
        public void ConfigureCoreHwm(
            AutoHwmProfile profile,
            ulong memoryLimitBytes,
            ulong budgetBytes
        ) { }

        public CoreHwmBudgetSnapshot GetCoreHwmBudgetSnapshot() => EmptyCoreHwmBudget.Snapshot;

        public void ResetCoreHwmBudgetMetrics() => throw new NotSupportedException();

        public void ConfigureApplicationJobQueue(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobQueue applicationJobQueue
        ) { }

        public IDealerSocket CreateDealerSocket() => throw new NotSupportedException();

        public IRouterSocket CreateRouterSocket() => throw new NotSupportedException();

        public void Shutdown() { }

        public IPubSocket CreatePublisherSocket() => throw new NotSupportedException();

        public ISubSocket CreateSubscriberSocket() => throw new NotSupportedException();

        public IZLinkBackendSpotNode CreateSpotNode(string meshName) => nodes[meshName];

        public IZLinkBackendStreamSocket CreateStreamSocket(
            string standaloneMeshName,
            IZLinkBackendSpotNode? actorDispatchNode = null
        ) => throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static async ValueTask<ulong> PublishMeshLocalSpotAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkLocationOwnerToken owner,
        string stableType,
        string spotId,
        string meshName,
        RoutingId nodeRid
    )
    {
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        if (await store.ReadAuthorityAsync(key) is ZLinkAuthorityReadResult.Found found)
            return found.Snapshot.ObjectGeneration;

        var payload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
            new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Ready,
                stableType,
                spotId,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                meshName,
                nodeRid,
                1
            )
        );
        var reserve = await store.ReserveAsync(
            new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.UserSpot,
                key,
                stableType,
                ReadOnlyMemory<byte>.Empty,
                new ZLinkMeshNodeDescriptorKey(meshName, nodeRid),
                1,
                owner,
                payload,
                new ZLinkCapacityVector(
                    0,
                    1,
                    new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, stableType, 1)
                )
            )
        );
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(reserve);
        _ = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(reserved.Reservation, payload)
        );
        var committed = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(key)
        );
        return committed.Snapshot.ObjectGeneration;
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

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task Two_actors_authority_exhaustion_and_cancellation_preserve_error_with_shell_commits(
        int shellCommitted
    )
    {
        var node = new CapturingSpotNode();
        var actorADone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var cancellation = new CancellationTokenSource();
        const string actorBKey = "authority\0actor\0actor-b";
        var actorAAuthorityKey = ZLinkAuthorityKeyCodec.EncodeActor("actor-a");
        InterceptingActorAuthorityStore? storeWrapper = null;
        ZLinkMeshNodeDescriptor? targetDescriptor = null;
        var (runtime, actorARef) = await CreateStartedRuntimeAsync(
            node,
            actorRelocationEnabled: true,
            locationStoreWrapper: inner =>
            {
                storeWrapper = new InterceptingActorAuthorityStore(inner);
                return storeWrapper;
            },
            meshResolverWrapper: inner => new SingleTargetMeshResolver(
                inner,
                () => targetDescriptor
            )
        );
        try
        {
            var authorityStore = RequireLocationStore(runtime);
            var actorBRef = await CreateTrackedLocalActorOwnershipAsync(
                authorityStore,
                runtime.LocationLifecycle!.OwnerToken,
                runtime.LocationLifecycle.ActorOwnership,
                actorARef with
                {
                    ActorId = "actor-b",
                },
                CancellationToken.None
            );
            _ = RegisterProbeActor(runtime, actorARef);
            _ = RegisterProbeActor(runtime, actorBRef);
            var sourceDescriptor = (
                await authorityStore.ListMeshNodesAsync("entry", default, default)
            ).Items.Single(item => item.Rid == node.RoutingId);
            targetDescriptor = CreateActorTargetDescriptor(sourceDescriptor);
            AdmitTargetPeer(node, targetDescriptor);
            var runtimeRepository = Assert.IsType<ZLinkProviderLocationRepository>(
                runtime.Registration.Locations.ResolveStore()
            );
            var previousObserved = runtimeRepository.AuthorityObservedAsync;
            runtimeRepository.AuthorityObservedAsync = async (key, version) =>
            {
                if (key == actorAAuthorityKey)
                {
                    actorADone.TrySetResult();
                    throw new ZLinkAuthorityGenerationExhaustedException(
                        "authority generation exhausted"
                    );
                }
                if (previousObserved is not null)
                    await previousObserved(key, version).ConfigureAwait(false);
            };
            storeWrapper!.OnRead = async (key, ct) =>
            {
                if (key.Value == actorBKey)
                {
                    await actorADone.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    cancellation.Cancel();
                    ct.ThrowIfCancellationRequested();
                }
                return null;
            };

            var workloads = await ExecuteWithShellCommitsAsync(
                runtime,
                shellCommitted,
                cancellation.Token
            );

            Assert.False(workloads.Completed);
            Assert.True(workloads.AuthorityError);
            Assert.Equal((ulong)shellCommitted, workloads.CommittedUnitCount);
            Assert.Equal(ZLinkRelocationCommitKnowledge.Unknown, workloads.CommitKnowledge);
            Assert.False(workloads.SourceTerminalized);
            Assert.True(workloads.HasNonCancelUnknownCommit);
            Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, workloads.TerminalReason);

            await AssertRelocationEndsInErrorWithoutRestoreAsync(workloads);
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    [Theory]
    [InlineData("destroy", false)]
    [InlineData("destroy", true)]
    [InlineData("expire", false)]
    [InlineData("expire", true)]
    [InlineData("restore", false)]
    [InlineData("restore", true)]
    public async Task Source_removal_without_target_commit_does_not_count_as_migration(
        string reason,
        bool yieldBeforeTargetResolution
    )
    {
        var node = new CapturingSpotNode();
        using var cancellation = new CancellationTokenSource();
        ZLinkMeshNodeDescriptor? targetDescriptor = null;
        var callerThreadId = 0;
        var inStartCall = false;
        var targetsResolved = false;
        var resolvedSynchronously = false;
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            actorRelocationEnabled: true,
            meshResolverWrapper: inner => new SingleTargetMeshResolver(
                inner,
                () => targetDescriptor,
                onTargetResolved: () =>
                {
                    Volatile.Write(ref targetsResolved, true);
                    if (
                        Volatile.Read(ref inStartCall)
                        && Environment.CurrentManagedThreadId == Volatile.Read(ref callerThreadId)
                    )
                        Volatile.Write(ref resolvedSynchronously, true);
                }
            )
        );
        try
        {
            _ = RegisterProbeActor(runtime, actorRef);
            var authorityStore = RequireLocationStore(runtime);
            var sourceDescriptor = (
                await authorityStore.ListMeshNodesAsync("entry", default, default)
            ).Items.Single(item => item.Rid == node.RoutingId);
            targetDescriptor = CreateActorTargetDescriptor(sourceDescriptor);

            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            state.Handoff.BeginCapture();
            // Pause the drain continuation only after it has reached source-completion wait.
            var waitingForSourceCompletion = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var pauseOnResume = false;
            var resumed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var removed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var waiter = new AsyncLocal<bool>(change =>
            {
                if (!change.ThreadContextChanged)
                    return;
                if (
                    !change.CurrentValue
                    && change.PreviousValue
                    && Volatile.Read(ref targetsResolved)
                )
                {
                    waitingForSourceCompletion.TrySetResult();
                    return;
                }
                if (
                    Volatile.Read(ref pauseOnResume)
                    && change.CurrentValue
                    && resumed.TrySetResult()
                )
                    removed.Task.Wait(TimeSpan.FromSeconds(5));
            });
            Task? holdStateGate = null;
            TaskCompletionSource? releaseStateGate = null;
            if (yieldBeforeTargetResolution)
            {
                var gateHeld = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                releaseStateGate = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                holdStateGate = Task.Run(async () =>
                {
                    await state.ExecuteLockedAsync(
                        () =>
                        {
                            gateHeld.SetResult();
                            releaseStateGate.Task.Wait(TimeSpan.FromSeconds(5));
                        },
                        CancellationToken.None
                    );
                });
                await gateHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            Volatile.Write(ref callerThreadId, Environment.CurrentManagedThreadId);
            Volatile.Write(ref inStartCall, true);
            waiter.Value = true;
            var drain = runtime
                .DrainActorsAsync(DateTimeOffset.UtcNow.AddSeconds(5), cancellation.Token)
                .AsTask();
            Volatile.Write(ref inStartCall, false);
            waiter.Value = false;
            if (Volatile.Read(ref resolvedSynchronously))
                waitingForSourceCompletion.TrySetResult();
            Assert.False(drain.IsCompleted);
            if (releaseStateGate is not null)
            {
                releaseStateGate.SetResult();
                await holdStateGate!.WaitAsync(TimeSpan.FromSeconds(5));
            }
            await waitingForSourceCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Volatile.Write(ref pauseOnResume, true);

            if (reason == "destroy")
            {
                var cancel = cancellation.CancelAsync();
                await resumed.Task.WaitAsync(TimeSpan.FromSeconds(5));
                state.InvalidateRuntimeGeneration();
                removed.SetResult();
                await cancel;
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => drain);
                return;
            }

            if (reason == "expire")
                _ = state.Handoff.ExpireSourceCapture(actorRef);
            else
                _ = state.Handoff.AbortCapture();
            _ = state.ClearAfterDestroy();
            removed.SetResult();

            var result = await drain.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(result.Completed);
            Assert.Equal(0UL, result.CommittedUnitCount);
            Assert.Equal(ZLinkRelocationCommitKnowledge.NotCommitted, result.CommitKnowledge);
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task Two_actors_commit_and_cancellation_preserve_commit_count_with_shell_commits(
        int shellCommitted
    )
    {
        var node = new CapturingSpotNode();
        var actorBEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var actorARetired = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var cancellation = new CancellationTokenSource();
        const string actorBKey = "authority\0actor\0actor-b";
        InterceptingActorAuthorityStore? storeWrapper = null;
        ZLinkMeshNodeDescriptor? targetDescriptor = null;
        var (runtime, actorARef) = await CreateStartedRuntimeAsync(
            node,
            actorRelocationEnabled: true,
            locationStoreWrapper: inner =>
            {
                storeWrapper = new InterceptingActorAuthorityStore(inner);
                return storeWrapper;
            },
            meshResolverWrapper: inner => new SingleTargetMeshResolver(
                inner,
                () => targetDescriptor
            )
        );
        try
        {
            var authorityStore = RequireLocationStore(runtime);
            var actorBRef = await CreateTrackedLocalActorOwnershipAsync(
                authorityStore,
                runtime.LocationLifecycle!.OwnerToken,
                runtime.LocationLifecycle.ActorOwnership,
                actorARef with
                {
                    ActorId = "actor-b",
                },
                CancellationToken.None
            );
            _ = RegisterProbeActor(runtime, actorARef);
            _ = RegisterProbeActor(runtime, actorBRef);
            var sourceDescriptor = (
                await authorityStore.ListMeshNodesAsync("entry", default, default)
            ).Items.Single(item => item.Rid == node.RoutingId);
            targetDescriptor = CreateActorTargetDescriptor(sourceDescriptor);
            AdmitTargetPeer(node, targetDescriptor);

            var actorAState = runtime.GetOrCreateActorState(actorARef.ActorId);
            actorAState.Handoff.BeginCapture();
            actorAState.Handoff.SealCapture();
            _ = actorAState.Handoff.FreezeCaptureCommitBoundary();
            _ = actorAState.Handoff.CutoverCaptureToMessageFollow(
                0,
                actorARef,
                actorARef with
                {
                    NodeRid = targetDescriptor.Rid,
                },
                "entry",
                sourceNodeGeneration: 1,
                targetNodeGeneration: targetDescriptor.LifecycleGeneration,
                sourceAuthorityOwnerGeneration: 1,
                targetAuthorityOwnerGeneration: 2,
                sourceOwnerLeaseGeneration: 1,
                targetOwnerLeaseGeneration: (ulong)targetDescriptor.LeaseGeneration,
                TimeSpan.FromSeconds(5)
            );
            Assert.True(actorAState.Handoff.IsSourceMigrationInProgress);

            storeWrapper!.OnRead = async (key, ct) =>
            {
                if (key.Value == actorBKey)
                {
                    actorBEntered.TrySetResult();
                    await actorARetired.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    cancellation.Cancel();
                    ct.ThrowIfCancellationRequested();
                }
                return null;
            };

            var drainTask = ExecuteWithShellCommitsAsync(
                    runtime,
                    shellCommitted,
                    cancellation.Token
                )
                .AsTask();
            await actorBEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            actorAState.RetireMigratedActorInstance(actorARef);
            actorARetired.TrySetResult();

            var workloads = await drainTask.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.False(workloads.Completed);
            Assert.False(workloads.AuthorityError);
            Assert.Equal((ulong)shellCommitted + 1UL, workloads.CommittedUnitCount);
            Assert.Equal(ZLinkRelocationCommitKnowledge.Unknown, workloads.CommitKnowledge);
            Assert.False(workloads.SourceTerminalized);
            Assert.False(workloads.HasNonCancelUnknownCommit);
            Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, workloads.TerminalReason);

            await AssertRelocationEndsInErrorWithoutRestoreAsync(workloads);
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    [Fact]
    public async Task Two_actors_cancellation_only_rethrows_cancellation()
    {
        var node = new CapturingSpotNode();
        using var cancellation = new CancellationTokenSource();
        var entered = 0;
        var bothEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        const string actorAKey = "authority\0actor\0actor-a";
        const string actorBKey = "authority\0actor\0actor-b";
        InterceptingActorAuthorityStore? storeWrapper = null;
        ZLinkMeshNodeDescriptor? targetDescriptor = null;
        var (runtime, actorARef) = await CreateStartedRuntimeAsync(
            node,
            actorRelocationEnabled: true,
            locationStoreWrapper: inner =>
            {
                storeWrapper = new InterceptingActorAuthorityStore(inner);
                return storeWrapper;
            },
            meshResolverWrapper: inner => new SingleTargetMeshResolver(
                inner,
                () => targetDescriptor
            )
        );
        try
        {
            var authorityStore = RequireLocationStore(runtime);
            var actorBRef = await CreateTrackedLocalActorOwnershipAsync(
                authorityStore,
                runtime.LocationLifecycle!.OwnerToken,
                runtime.LocationLifecycle.ActorOwnership,
                actorARef with
                {
                    ActorId = "actor-b",
                },
                CancellationToken.None
            );
            _ = RegisterProbeActor(runtime, actorARef);
            _ = RegisterProbeActor(runtime, actorBRef);
            var sourceDescriptor = (
                await authorityStore.ListMeshNodesAsync("entry", default, default)
            ).Items.Single(item => item.Rid == node.RoutingId);
            targetDescriptor = CreateActorTargetDescriptor(sourceDescriptor);
            AdmitTargetPeer(node, targetDescriptor);
            storeWrapper!.OnRead = async (key, ct) =>
            {
                if (key.Value == actorAKey || key.Value == actorBKey)
                {
                    if (Interlocked.Increment(ref entered) == 2)
                    {
                        cancellation.Cancel();
                        bothEntered.TrySetResult();
                    }
                    await bothEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    ct.ThrowIfCancellationRequested();
                }
                return null;
            };

            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await ExecuteWithShellCommitsAsync(runtime, 0, cancellation.Token)
            );
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    private static ValueTask<ZLinkRelocationWorkloadDrainResult> ExecuteWithShellCommitsAsync(
        ZLinkFrameworkRuntime runtime,
        int shellCommitted,
        CancellationToken cancellationToken
    )
    {
        var coordinator = new ZLinkRelocationWorkloadCoordinator(
            (phase, _) =>
                ValueTask.FromResult(
                    phase == ZLinkSpotRelocationPhase.PerActorShells
                        ? new ZLinkSpotDrainResult(
                            true,
                            (ulong)shellCommitted,
                            null,
                            shellCommitted != 0
                                ? ZLinkRelocationCommitKnowledge.Committed
                                : ZLinkRelocationCommitKnowledge.NotCommitted,
                            true
                        )
                        : new ZLinkSpotDrainResult(
                            true,
                            0,
                            null,
                            ZLinkRelocationCommitKnowledge.NotCommitted,
                            true
                        )
                ),
            runtime.DrainActorsAsync
        );
        return coordinator.DrainAsync(
            new ZLinkRelocationWorkloadDrainControl(
                static () => false,
                cancellationToken,
                DateTimeOffset.UtcNow.AddSeconds(5)
            )
        );
    }

    private static async Task AssertRelocationEndsInErrorWithoutRestoreAsync(
        ZLinkRelocationWorkloadDrainResult workloads
    )
    {
        var restoreServingCalls = 0;
        var reopenAdmissionCalls = 0;
        var operations = new ZLinkDrainExecutionOperations(
            HasAutoConnect: false,
            HasLocationRuntime: false,
            QuiesceServingChannels: static _ => ValueTask.FromResult(true),
            MarkDraining: static _ => ValueTask.FromResult(true),
            RestoreServing: _ =>
            {
                restoreServingCalls++;
                return ValueTask.FromResult(true);
            },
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
            DrainRelocationWorkloads: _ => ValueTask.FromResult(workloads),
            DrainStreamSessions: static (_, _) => ValueTask.FromResult(true),
            FreezeOwnerWrites: static _ => ValueTask.CompletedTask,
            CleanupOwner: static _ => ValueTask.CompletedTask,
            GetRemainderCounts: static () => new ZLinkDrainRemainderCounts(0, 0, 0, 0),
            StopRuntime: static (_, _, _) => ValueTask.CompletedTask,
            ForceStopRuntime: static _ => ValueTask.CompletedTask,
            StopAutoConnect: static _ => ValueTask.CompletedTask,
            StopLocation: static _ => ValueTask.CompletedTask,
            CaptureRelocationFence: static () => new ZLinkRelocationAdmissionFence(1),
            AcquireRelocationRollback: static _ => new ZLinkRelocationRollbackLease(),
            ReopenRelocationAdmissions: (_, _) =>
            {
                reopenAdmissionCalls++;
                return true;
            }
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        using var maintenance = new ZLinkFrameworkMaintenanceRuntime(
            new AuditRuntimeFailureReporter(),
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException()
        );
        maintenance.MarkServing();
        var relocateResult = await maintenance.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocateResult.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, relocateResult.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Error, maintenance.Status.State);
        Assert.Equal(0, restoreServingCalls);
        Assert.Equal(0, reopenAdmissionCalls);
    }

    private static ZLinkMeshNodeDescriptor CreateActorTargetDescriptor(
        ZLinkMeshNodeDescriptor source
    ) =>
        source with
        {
            Rid = RoutingId.From("target-actor-node"),
            LifecycleGeneration = checked(source.LifecycleGeneration + 1),
            OwnerId = "target-actor-owner",
            LeaseGeneration = Math.Max(1, source.LeaseGeneration),
            EntrySpotId = "entry-target",
            ApplicationVersion = 0,
            State = ZLinkFrameworkRuntimeState.Serving,
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            PlacementWeight = Math.Max(1, source.PlacementWeight),
            DescriptorRevision = checked(source.DescriptorRevision + 1),
        };

    private static void AdmitTargetPeer(
        CapturingSpotNode node,
        ZLinkMeshNodeDescriptor targetDescriptor
    ) =>
        node.AdmittedMeshPeers.Add(
            new MeshNodePeer(
                1,
                MeshPeerSource.Discovery,
                MeshPeerState.Admitted,
                targetDescriptor.Rid,
                targetDescriptor.LifecycleGeneration,
                targetDescriptor.DescriptorRevision,
                targetDescriptor.Endpoint,
                1,
                0,
                1
            )
        );

    private sealed class InterceptingActorAuthorityStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        public Func<
            ZLinkStoreKey,
            CancellationToken,
            ValueTask<ZLinkStoreReadResult?>
        >? OnRead { get; set; }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken ct = default
        )
        {
            if (OnRead is { } onRead)
            {
                var intercepted = await onRead(key, ct).ConfigureAwait(false);
                if (intercepted is not null)
                    return intercepted;
            }
            return await inner.ReadAsync(key, ct).ConfigureAwait(false);
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken ct = default
        ) => inner.WriteAsync(request, ct);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken ct = default
        ) => inner.ScanAsync(request, ct);
    }

    private sealed class SingleTargetMeshResolver(
        IZLinkMeshNodeLocationResolver inner,
        Func<ZLinkMeshNodeDescriptor?> target,
        Action? onTargetResolved = null
    ) : IZLinkMeshNodeLocationResolver
    {
        public async ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ListLiveMeshNodesAsync(
            string meshName,
            CancellationToken cancellationToken = default
        )
        {
            if (target() is { } descriptor)
            {
                onTargetResolved?.Invoke();
                return [descriptor];
            }
            return await inner
                .ListLiveMeshNodesAsync(meshName, cancellationToken)
                .ConfigureAwait(false);
        }
    }
}
