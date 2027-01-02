using System.Collections.Concurrent;
using System.Diagnostics;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Host;

internal readonly record struct ZLinkStandaloneActorRelocationDestination(
    string SpotId,
    ulong SpotObjectGeneration,
    ZLinkSpotKind SpotKind,
    RoutingId NodeRid,
    ulong NodeLifecycleGeneration,
    string MeshName,
    ZLinkLocationOwnerToken Owner
);

internal enum ZLinkStandaloneActorRelocationResult
{
    Committed,
    Deferred,
    TargetRejected,
    Skipped,
}

/// <summary>How the source settled one relocation attempt (relocation flow §4.4).</summary>
internal enum ZLinkSourceSettlement
{
    TargetCommitted,
    SourcePreserved,
    SourceLeaseExpired,
}

// For TargetCommitted, Snapshot is the current first-target Follow fence;
// it is absent after a subsequent move or when actorLeft proves commit (location runtime §10).
internal readonly record struct ZLinkSourceSettlementResult(
    ZLinkSourceSettlement Outcome,
    ZLinkAuthoritySnapshot? Snapshot,
    ZLinkFrameworkErrorKind PreserveFailureKind = ZLinkFrameworkErrorKind.DeadlineExceeded
);

/// <summary>
/// Owns maintenance relocation for Actors that are attached to an Entry Spot.
/// Application join admission is deliberately outside this module: a maintenance
/// relocation restores an existing Actor under an exact authority fence and is
/// not a new application-level join.
/// </summary>
internal sealed class ZLinkStandaloneActorRelocationRuntime(
    ZLinkFrameworkRuntime runtime,
    ZLinkActorSessionManager actorSessions,
    ZLinkFrameworkRegistration registration
)
{
    internal const ulong InitialTargetAttemptGeneration = 1;
    private static readonly TimeSpan TargetAbortRetention = TimeSpan.FromMinutes(5);
    internal readonly ConcurrentDictionary<AttemptKey, AttemptSlot> _targetAttempts = new();
    private int _targetAttemptAdmissionSealed;
    private readonly ConcurrentDictionary<TaskCompletionSource, byte> _targetDiscards = new();

    internal string[] SnapshotPendingAttemptNames() =>
        _targetAttempts.Keys.Select(static key => key.ToString()).ToArray();

    private bool IsSourceOwnerLeaseLost(ZLinkLocationOwnerToken? sourceOwner)
    {
        var locations = runtime.LocationRuntime;
        if (locations is null)
            return false;
        if (sourceOwner is { } expected)
            return !locations.IsOwnerLeaseValid(expected);
        return !locations.HasOwnerLease;
    }

    private ZLinkActorRelocationFailureException CreateDiscardedActorFailure(
        ZLinkActorRuntimeState actorState,
        ZLinkLocationOwnerToken? sourceOwner
    ) =>
        new(
            ZLinkFrameworkRelocationReason.RelocationFailed,
            ZLinkRelocationCommitKnowledge.NotCommitted,
            true,
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorState.ActorId}' was discarded after execution right loss during relocation."
            ),
            authorityError: IsSourceOwnerLeaseLost(sourceOwner),
            discardedByExecutionRightLoss: true
        );

    internal async ValueTask<ZLinkStandaloneActorRelocationResult> RelocateSourceAsync(
        ZLinkActorRuntimeState actorState,
        ZLinkMeshNodeDescriptor target,
        DateTimeOffset absoluteDeadline,
        CancellationToken cancellationToken,
        ZLinkLocationOwnerToken? sourceOwner = null
    )
    {
        var effectiveSourceOwner =
            sourceOwner
            ?? actorState.Context?.SourceOwnerToken
            ?? (runtime.LocationRuntime?.TryGetLiveOwnerToken(out var liveOwner) == true
                ? liveOwner
                : (ZLinkLocationOwnerToken?)null);
        if (actorState.IsDiscardedByExecutionRightLoss)
            throw CreateDiscardedActorFailure(actorState, effectiveSourceOwner);
        var deadline = Stopwatch.GetElapsedTime(0) + (absoluteDeadline - DateTimeOffset.UtcNow);
        var sourceActivation = actorState.LiveActivation;
        var actor = actorState.Actor;
        var sourceRef = actorState.NativeActorRef;
        var actorType = actorState.ActorType;
        //  두 거부 조건이 같은 열거값으로 합쳐져 호출자는 무엇 때문인지 알 수
        //  없다. 특히 아래 동일-node 검사는 `Descriptor.Rid`로 하는데 후보를
        //  거르는 쪽은 `Target.NodeRid`를 쓰므로, 두 식별자가 어긋나면 필터를
        //  통과한 후보가 여기서 전부 거부된다. 어느 쪽인지 남긴다.
        if (actor is null || sourceRef is null || string.IsNullOrWhiteSpace(actorType))
        {
            var initialDecision = await actorState
                .WaitForRelocationDecisionAsync(cancellationToken)
                .ConfigureAwait(false);
            if (initialDecision == ZLinkRelocationEligibility.Discarded)
                throw CreateDiscardedActorFailure(actorState, effectiveSourceOwner);
            if (initialDecision == ZLinkRelocationEligibility.Skip)
                return ZLinkStandaloneActorRelocationResult.Skipped;
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"relocation_target_rejected reason=incomplete_actor_state actor={actorState.ActorId}"
            );
            return ZLinkStandaloneActorRelocationResult.TargetRejected;
        }
        if (target.Rid == sourceRef.Value.NodeRid)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"relocation_target_rejected reason=target_is_source actor={actorState.ActorId} targetRid={target.Rid} sourceRid={sourceRef.Value.NodeRid}"
            );
            return ZLinkStandaloneActorRelocationResult.TargetRejected;
        }
        ZLinkActorRelocationRegistry.TryResolve(
            registration,
            actorType,
            sourceRef.Value.NodeRid,
            out var relocation
        );
        if (relocation is null || relocation.PolicyKind == 0)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Relocation is disabled for Actor '{actorState.ActorId}'."
            );

        var beforeReadDecision = await actorState
            .WaitForRelocationDecisionAsync(cancellationToken)
            .ConfigureAwait(false);
        if (beforeReadDecision == ZLinkRelocationEligibility.Discarded)
            throw CreateDiscardedActorFailure(actorState, effectiveSourceOwner);
        if (beforeReadDecision == ZLinkRelocationEligibility.Skip)
            return ZLinkStandaloneActorRelocationResult.Skipped;
        var authorityStore =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException(
                "Standalone Actor relocation requires a Location Store."
            );
        var read = await authorityStore
            .ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorState.ActorId),
                cancellationToken
            )
            .ConfigureAwait(false);
        var afterReadDecision = await actorState
            .WaitForRelocationDecisionAsync(cancellationToken, read)
            .ConfigureAwait(false);
        if (afterReadDecision == ZLinkRelocationEligibility.Discarded)
            throw CreateDiscardedActorFailure(actorState, effectiveSourceOwner);
        if (afterReadDecision == ZLinkRelocationEligibility.Skip)
            return ZLinkStandaloneActorRelocationResult.Skipped;
        if (
            read is not ZLinkAuthorityReadResult.Found found
            || found.Snapshot.ObjectGeneration != sourceRef.Value.Generation
            || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                found.Snapshot.Payload.Span,
                out var sourceAuthority
            )
            || sourceAuthority.NodeRid != sourceRef.Value.NodeRid
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{actorState.ActorId}' authority changed before maintenance relocation."
            );

        if (
            !ZLinkStandaloneActorRelocationPrecommitCoordinator.CanBeginPreparing(
                found.Snapshot,
                sourceAuthority
            )
        )
            throw new ZLinkActorRelocationFailureException(
                ZLinkFrameworkRelocationReason.OperationInProgress,
                ZLinkRelocationCommitKnowledge.NotCommitted,
                false,
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    ZLinkStandaloneActorRelocationPrecommitCoordinator.ActiveHandoffPublicationMessage
                )
            );

        var sourceNode = runtime.GetSpotNodeRuntime(
            sourceAuthority.MeshName,
            sourceRef.Value.NodeRid
        );
        var relocationId = Guid.NewGuid();
        var handoffId = relocationId.ToString("N");
        //  Drain이 끄는 per-actor relocation도 remote-join 경로와 같은 terminal
        //  metric을 남겨야 한다. 여기가 없으면 `zlink.relocation.completed`는
        //  application이 직접 옮긴 경우에만 올라간다.
        var relocationMetric = ZLinkRuntimeMetrics.CreateRelocation(
            actor.Context.MeshName,
            ZLinkRelocationMetricObjectKind.Actor,
            relocation.PolicyKind != 2
                ? ZLinkRelocationMetricPolicy.Recreate
                : ZLinkRelocationMetricPolicy.Snapshot,
            runtime.Flow,
            actorState.ActorId
        );
        var captureStarted = false;
        var committed = false;
        var settlementStarted = false;
        var sourceTerminalized = false;
        ZLinkActorBoundSession? sealedSession = null;
        IZLinkBackendCanonicalRelocation? canonical = null;
        ZLinkServiceWireCodec.RelocationPrepareRecord? prepare = null;
        var precommit = new ZLinkStandaloneActorRelocationPrecommitCoordinator(authorityStore);
        ZLinkAuthoritySnapshot? precommitSnapshot = null;
        var acceptedCount = 0;
        var interruption = ZLinkRelocationInterruptionOperation.Disabled;
        var sessionRelocationContext = ZLinkSessionRelocationContext.Create(
            relocationId,
            found.Snapshot.OwnerId,
            checked((ulong)found.Snapshot.OwnerLeaseGeneration),
            sourceAuthority.NodeRid,
            sourceAuthority.NodeGeneration,
            found.Snapshot.StoreVersion
        );
        ZLinkSourceSettlement? settled = null;
        using var sourceStop = runtime.CreateSourceStopDeadline();
        var stopDeadline = sourceStop.Token;
        //  A failure here happened before the cutover submission, so no target
        //  commit can exist (the settlement owns every outcome after it).
        void RequireSourceAuthority(ZLinkAuthorityReadResult current, bool requireStoreVersion)
        {
            if (
                !ZLinkStandaloneActorRelocationPrecommitCoordinator.IsExactSourceAuthority(
                    current,
                    found.Snapshot,
                    sourceAuthority,
                    requireStoreVersion
                )
            )
                throw DataLost(
                    $"Actor '{actorState.ActorId}' authority changed to an unrelated owner during relocation."
                );
        }
        //  Returns every retained copy to the source and reopens it: a failure
        //  before the cutover submission or a confirmed source Preserve.
        async ValueTask RestoreSourceAsync()
        {
            if (stopDeadline.IsCancellationRequested)
                throw ZLinkAuthorityUnsettledAtStopException.ClassifyStopFailure(
                    sourcePreserved: settled == ZLinkSourceSettlement.SourcePreserved
                );
            if (captureStarted)
            {
                await runtime
                    .RestoreStandaloneActorRelocationSourceAsync(
                        actorState,
                        sourceAuthority.MeshName
                    )
                    .ConfigureAwait(false);
                if (settled == ZLinkSourceSettlement.SourcePreserved)
                    relocationMetric.CompleteSource(settled);
            }
            if (sealedSession is { } session && !stopDeadline.IsCancellationRequested)
                await AbortSessionRouteBestEffortAsync(
                        actorState.ActorId,
                        session,
                        sessionRelocationContext,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            sourceTerminalized = true;
        }
        try
        {
            var route = default(ZLinkRemoteActorBoundSessionRoute);
            if (actorState.TryGetBoundSession(out var bound))
            {
                sealedSession = await SealSessionRouteAsync(
                        actorState,
                        bound,
                        sessionRelocationContext,
                        target,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (sealedSession is { } sealedBinding)
                    route = ToRemoteRoute(sealedBinding);
            }

            if (
                await actorState
                    .TryBeginHandoffCaptureAsync(cancellationToken)
                    .ConfigureAwait(false)
                is null
            )
            {
                if (sealedSession is { } skippedSession)
                    await AbortSessionRouteBestEffortAsync(
                            actorState.ActorId,
                            skippedSession,
                            sessionRelocationContext,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                if (actorState.IsDiscardedByExecutionRightLoss)
                    throw CreateDiscardedActorFailure(actorState, effectiveSourceOwner);
                return ZLinkStandaloneActorRelocationResult.Skipped;
            }
            relocationMetric.Start();
            captureStarted = true;
            interruption = runtime.RelocationInterruption.Start(
                ZLinkRelocationUnitKind.Actor,
                sourceActivation is null ? "entry" : "per_actor"
            );
            var applicationState = await ZLinkActorRelocationRegistry
                .CaptureAsync(runtime.Services, relocation, actor, cancellationToken)
                .ConfigureAwait(false);
            ValidateRelocationStateBound(actorState.ActorId, applicationState);
            // Switch ingress to the bounded final hold while the immutable
            // journal is built. Accepted records keep the source owner values
            // recorded at acceptance; relocation does not read them again
            // (Location runtime §9.3).
            //  Spec 30 §11: the SafeToShutdown obligation starts at
            //  seal, not at cutover — waiting until cutover
            //  would let a shutdown query race the seal-to-cutover
            //  window. Attaching the token in the same locked call as
            //  the seal closes the window where a status read could
            //  observe the seal without the obligation counted, or an
            //  abort could race the attach.
            actorState.Handoff.SealCapture(runtime.BeginPendingRelocationUnit());
            var semanticSealRecords = CreateAcceptedRecords(actorState.Handoff.SnapshotFrames());
            precommitSnapshot = await precommit
                .BeginPreparingAsync(
                    found.Snapshot,
                    sourceAuthority,
                    relocationId,
                    registration.ApplicationVersion,
                    cancellationToken,
                    runtime.ForceStopToken
                )
                .ConfigureAwait(false);
            var destination = ResolveDestination(sourceActivation, target);
            var initialEnvelope = ZLinkCanonicalActorRelocationWriter.CreateInitial(
                CreateImmutableRoot(
                    precommitSnapshot,
                    sourceAuthority,
                    destination,
                    relocationId,
                    applicationState,
                    semanticSealRecords,
                    route,
                    maintenancePolicy: ToMaintenancePolicy(relocation.PolicyKind)
                ),
                registration.ApplicationVersion
            );
            //  Direct transfer (spec 28 §4.2): the captured envelope is
            //  encoded once into source memory — the single handoff
            //  origin — and never written to the Relocation Store.
            var transferPayload = ZLinkRelocationTransferPayload.Create(
                initialEnvelope,
                registration.Locations.Options.RelocationPayloadChunkLimit
            );
            precommitSnapshot = await precommit
                .CaptureAsync(
                    precommitSnapshot,
                    initialEnvelope,
                    cancellationToken,
                    runtime.ForceStopToken
                )
                .ConfigureAwait(false);

            if (sourceNode.Node is not IZLinkBackendCanonicalRelocation backend)
                throw new ZLinkConfigurationException(
                    "The source MeshNode does not support canonical relocation commands."
                );
            canonical = backend;
            //  Same pre-precommit Coordinator fence as the remote-join
            //  path (ZLinkActorRemoteJoiner.cs): sessionRelocationContext
            //  above already fences on found.Snapshot (pre-BeginPreparing
            //  StoreVersion) — Prepare must reuse that same baseline, not
            //  the post-Capture precommitSnapshot, whose StoreVersion has
            //  already rotated past what the durable ZLJR/saved-work
            //  recovery carries.
            prepare = CreatePrepare(
                found.Snapshot,
                sourceAuthority,
                target,
                initialEnvelope,
                transferPayload,
                registration.ApplicationVersion,
                absoluteDeadline
            );
            if (sealedSession is { } participant)
                await runtime
                    .ConfirmSessionOrderAsync(
                        actorState.ActorId,
                        sourceRef.Value.NodeRid,
                        participant,
                        sessionRelocationContext,
                        target.Rid,
                        target.LifecycleGeneration,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            _ = await canonical
                .PrepareCanonicalRelocationAsync(
                    target.Rid,
                    prepare,
                    transferPayload,
                    RemainingTimeout(deadline),
                    cancellationToken
                )
                .ConfigureAwait(false);
            var commitBoundary = actorState.Handoff.FreezeCaptureCommitBoundary();
            var acceptedRecords = CreateAcceptedRecords(commitBoundary.Frames);
            acceptedCount = acceptedRecords.Count;
            var data = acceptedRecords
                .Skip(semanticSealRecords.Count)
                .Select(accepted => new ZLinkServiceWireCodec.RelocationDataRecord(
                    prepare.RelocationId,
                    prepare.TargetAttemptGeneration,
                    prepare.Coordinator,
                    ZLinkRelocationRole.Source,
                    prepare.Object,
                    ZLinkCanonicalActorAcceptedJournal.Encode(accepted, sourceRef.Value)
                ))
                .ToArray();
            //  Spec 28 §4.4: the cutover carries the boundary record
            //  count and the CRC-32C over the relayed pre-boundary
            //  records so the target can compare its staged relay span.
            var cutover = new ZLinkServiceWireCodec.RelocationCutoverRecord(
                prepare.RelocationId,
                prepare.TargetAttemptGeneration,
                prepare.Coordinator,
                ZLinkRelocationRole.Source,
                prepare.Object,
                checked((ulong)data.Length),
                ZLinkRelocationBoundaryBatch.EncodeAndComputeChecksum(data)
            );
            var boundaryCanonical = canonical;
            settlementStarted = true;
            var settlement = await SettleSourceAsync(
                    authorityStore,
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorState.ActorId),
                    found.Snapshot,
                    relocationId,
                    target,
                    deadline,
                    () => IsOwnerLeaseValid(found.Snapshot),
                    token =>
                        SubmitBoundaryAsync(
                            boundaryCanonical,
                            target.Rid,
                            data,
                            cutover,
                            token,
                            () => interruption.Complete()
                        ),
                    registration.Locations.Options.PollingInterval,
                    cancellationToken,
                    () => sourceNode.Node.ObservePeerRoute(target.Rid),
                    stopDeadline
                )
                .ConfigureAwait(false);
            if (settlement.Outcome != ZLinkSourceSettlement.TargetCommitted)
            {
                //  Relocation flow §4.4: a confirmed Preserve returns the
                //  retained work to the source; an expired source lease ends
                //  the unit without reopening its dispatch.
                settled = settlement.Outcome;
                var preserved = settlement.Outcome == ZLinkSourceSettlement.SourcePreserved;
                if (preserved)
                {
                    await runtime
                        .RecordAuthorityWriteAsync(
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorState.ActorId),
                            settlement.Snapshot!
                        )
                        .ConfigureAwait(false);
                    await RestoreSourceAsync().ConfigureAwait(false);
                }
                else
                {
                    relocationMetric.CompleteSource(settlement.Outcome);
                    await runtime
                        .FailStandaloneActorRelocationSourceAsync(actorState, sourceRef.Value)
                        .ConfigureAwait(false);
                }
                throw new ZLinkActorRelocationFailureException(
                    ZLinkFrameworkRelocationReason.RelocationFailed,
                    preserved
                        ? ZLinkRelocationCommitKnowledge.NotCommitted
                        : ZLinkRelocationCommitKnowledge.Unknown,
                    preserved,
                    new ZLinkFrameworkException(
                        preserved
                            ? ZLinkFrameworkErrorKind.DeadlineExceeded
                            : ZLinkFrameworkErrorKind.Unavailable,
                        preserved
                            ? $"Actor '{actorState.ActorId}' target commit was not confirmed before the Restore deadline; the source Preserve fence won."
                            : $"Actor '{actorState.ActorId}' source owner lease expired or its authority is Missing."
                    )
                );
            }
            committed = true;
            ZLinkActorHandoffFrames.CompleteBoundRequests(commitBoundary.Frames);
            relocationMetric.CompleteSource(settlement.Outcome);
            await CompleteCommittedSourceAsync(
                    actor,
                    actorState,
                    sourceRef.Value,
                    sourceAuthority,
                    found.Snapshot,
                    target,
                    acceptedCount,
                    settlement.Snapshot?.AuthorityOwnerGeneration,
                    cancellationToken
                )
                .ConfigureAwait(false);
            sourceTerminalized = true;
            return ZLinkStandaloneActorRelocationResult.Committed;
        }
        catch (ZLinkAuthorityUnsettledAtStopException unsettled)
        {
            //  Host relocation §14: no Store call and no authority change after the
            //  stop deadline; the source keeps every copy and the next owner lookup decides.
            throw new ZLinkActorRelocationFailureException(
                ZLinkFrameworkRelocationReason.RelocationFailed,
                ZLinkRelocationCommitKnowledge.Unknown,
                false,
                unsettled
            );
        }
        catch (Exception error) when (settled is null)
        {
            try
            {
                if (!settlementStarted)
                {
                    var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(
                        actorState.ActorId
                    );
                    var authority = await authorityStore
                        .ReadAuthorityAsync(authorityKey, stopDeadline)
                        .ConfigureAwait(false);
                    if (
                        authority is ZLinkAuthorityReadResult.Found current
                        && ZLinkStandaloneActorRelocationPrecommitCoordinator.IsSourcePrecommit(
                            current.Snapshot,
                            relocationId
                        )
                    )
                    {
                        var restored = await precommit
                            .AbortSourceAsync(
                                authorityKey,
                                relocationId,
                                stopDeadline,
                                () => settled = ZLinkSourceSettlement.SourcePreserved
                            )
                            .ConfigureAwait(false);
                        RequireSourceAuthority(
                            new ZLinkAuthorityReadResult.Found(restored),
                            requireStoreVersion: false
                        );
                        await runtime
                            .RecordAuthorityWriteAsync(authorityKey, restored)
                            .ConfigureAwait(false);
                    }
                    else if (authority is ZLinkAuthorityReadResult.Missing)
                    {
                        stopDeadline.ThrowIfCancellationRequested();
                        // Host relocation §13: the execution fence precedes local cleanup.
                        if (actorState.IsDiscardedByExecutionRightLoss)
                            throw CreateDiscardedActorFailure(actorState, effectiveSourceOwner);
                        throw new ZLinkActorRelocationFailureException(
                            ZLinkFrameworkRelocationReason.RelocationFailed,
                            ZLinkRelocationCommitKnowledge.NotCommitted,
                            false,
                            error,
                            authorityError: true
                        );
                    }
                    else
                        // Nothing was written here. The Actor can still run before its capture, so
                        // this read can be older than its own membership write.
                        RequireSourceAuthority(authority, requireStoreVersion: true);
                    await RestoreSourceAsync().ConfigureAwait(false);
                }
                if (
                    committed
                    || (
                        error is not OperationCanceledException
                        && !ZLinkActorRelocationFailureException.IsRetryableTargetFailure(error)
                    )
                )
                    throw new ZLinkActorRelocationFailureException(
                        committed
                            ? ZLinkFrameworkRelocationReason.RelocationFailed
                            : ZLinkActorRelocationFailureException.MapReason(error),
                        committed ? ZLinkRelocationCommitKnowledge.Committed
                            : settlementStarted ? ZLinkRelocationCommitKnowledge.Unknown
                            : ZLinkRelocationCommitKnowledge.NotCommitted,
                        sourceTerminalized,
                        error
                    );
                throw;
            }
            catch (Exception stopped)
                when (!settlementStarted
                    && !sourceTerminalized
                    && stopDeadline.IsCancellationRequested
                )
            {
                throw new ZLinkActorRelocationFailureException(
                    ZLinkFrameworkRelocationReason.RelocationFailed,
                    ZLinkRelocationCommitKnowledge.Unknown,
                    false,
                    stopped as ZLinkAuthorityUnsettledAtStopException
                        ?? ZLinkAuthorityUnsettledAtStopException.ClassifyStopFailure(
                            sourcePreserved: settled == ZLinkSourceSettlement.SourcePreserved,
                            error: stopped
                        )
                );
            }
            finally
            {
                relocationMetric.CompleteSource(
                    null,
                    error is OperationCanceledException
                        && runtime.ShutdownToken.IsCancellationRequested
                );
            }
        }
        finally
        {
            relocationMetric.CompleteSource(null);
            ZLinkFrameworkRuntime.CompleteSessionRelocation(sourceNode.Node, relocationId);
        }
    }

    /// <summary>
    /// Relocation flow §4.4, location runtime §6.1/§10: the source settles one
    /// attempt from the authority record, once. The same object with a newer
    /// generation and a different owner proves target commit → <see cref="ZLinkSourceSettlement.TargetCommitted"/>.
    /// From the Restore deadline on, with the target commit unconfirmed, the
    /// source runs its <c>Preserve</c> fence on the version the target CAS
    /// expects → <see cref="ZLinkSourceSettlement.SourcePreserved"/>. A remote Join
    /// can use its matching actorLeft as evidence if the authority is Missing.
    /// Missing without evidence or source lease expiry ends the attempt with
    /// <see cref="ZLinkSourceSettlement.SourceLeaseExpired"/>.
    /// A Store failure or a lost Preserve race is not an answer: the source
    /// keeps every copy and reads again. A different selected route makes
    /// the whole boundary batch and cutover eligible for retransmission.
    /// </summary>
    internal static async ValueTask<ZLinkSourceSettlementResult> SettleSourceAsync(
        IZLinkLocationRepository authorityStore,
        ZLinkAuthorityKey authorityKey,
        ZLinkAuthoritySnapshot source,
        Guid relocationId,
        ZLinkMeshNodeDescriptor target,
        TimeSpan restoreDeadline,
        Func<bool> isSourceLeaseValid,
        Func<CancellationToken, ValueTask>? submitBoundary,
        TimeSpan pollingInterval,
        CancellationToken cancellationToken,
        Func<ZLinkPeerRouteObservation> observeRoute,
        CancellationToken stopDeadline = default,
        (
            ZLinkActorSessionRegistry.SourceMembershipNotice Notice,
            Func<
                ValueTask<Task<ZLinkActorSessionRegistry.SourceMembershipReceipt?>?>
            > ObserveReceipt,
            Func<ValueTask<TimeSpan?>> OwnerAdmissionDeadline,
            TimeProvider Clock
        )? sourceMembership = null,
        bool preserveImmediately = false
    )
    {
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            stopDeadline
        );
        var precommit = new ZLinkStandaloneActorRelocationPrecommitCoordinator(authorityStore);
        var clock = sourceMembership?.Clock ?? TimeProvider.System;
        var interval = new ZLinkSourceSettlementInterval(pollingInterval);
        TimeSpan? missingObservedAt = null;
        ulong submittedGeneration = 0;
        var sourcePreserved = false;
        try
        {
            while (true)
            {
                //  Host relocation §14: at the stop deadline an undecided unit stays as it
                //  is. The source neither reads nor writes the Store for it again; the
                //  next owner lookup decides from the Store authority.
                stopDeadline.ThrowIfCancellationRequested();
                //  The Restore deadline is reached by time or by the caller's
                //  cancellation. From then on, only Stop can cancel the Store calls
                //  that settle the attempt. The source lease still bounds settlement
                //  (location runtime §6.1).
                var settleNow =
                    preserveImmediately
                    || cancellationToken.IsCancellationRequested
                    || clock.GetElapsedTime(0) >= restoreDeadline;
                var token = settleNow ? stopDeadline : attempt.Token;
                ZLinkAuthorityReadResult? read = null;
                if (missingObservedAt is null)
                {
                    try
                    {
                        read = await authorityStore
                            .ReadAuthorityAsync(authorityKey, token)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                        when (!settleNow
                            && cancellationToken.IsCancellationRequested
                            && !stopDeadline.IsCancellationRequested
                        )
                    {
                        // Re-enter the existing settlement loop with its deadline reached.
                        continue;
                    }
                    catch (Exception error)
                        when (ZLinkLocationStoreFailure.IsIndeterminate(error, token))
                    {
                        // Indeterminate: keep every copy and read again.
                    }

                    if (read is ZLinkAuthorityReadResult.Missing)
                        missingObservedAt = clock.GetElapsedTime(0);
                }
                stopDeadline.ThrowIfCancellationRequested();
                if (
                    read is ZLinkAuthorityReadResult.Found found
                    && found.Snapshot.ObjectGeneration == source.ObjectGeneration
                    && source.AuthorityOwnerGeneration is > 0 and <= long.MaxValue
                    && found.Snapshot.AuthorityOwnerGeneration is > 0 and <= long.MaxValue
                    && found.Snapshot.AuthorityOwnerGeneration > source.AuthorityOwnerGeneration
                    && (
                        !StringComparer.Ordinal.Equals(found.Snapshot.OwnerId, source.OwnerId)
                        || found.Snapshot.OwnerLeaseGeneration != source.OwnerLeaseGeneration
                    )
                )
                    // Location runtime §10: a later owner proves the first commit,
                    // but does not retain the first target's Message Follow fence.
                    return new(
                        ZLinkSourceSettlement.TargetCommitted,
                        StringComparer.Ordinal.Equals(found.Snapshot.OwnerId, target.OwnerId)
                        && found.Snapshot.OwnerLeaseGeneration == target.LeaseGeneration
                            ? found.Snapshot
                            : null
                    );
                if (missingObservedAt is null && settleNow && !isSourceLeaseValid())
                    return new(ZLinkSourceSettlement.SourceLeaseExpired, null);
                if (
                    read is ZLinkAuthorityReadResult.Found moved
                    && !ZLinkStandaloneActorRelocationPrecommitCoordinator.IsSourcePrecommit(
                        moved.Snapshot,
                        relocationId
                    )
                )
                    throw DataLost(
                        "Standalone Actor authority changed to an unrelated owner during relocation."
                    );
                if (missingObservedAt is null && settleNow)
                {
                    if (
                        read is ZLinkAuthorityReadResult.Found captured
                        && ZLinkStandaloneActorRelocationPrecommitCoordinator.IsSourcePrecommit(
                            captured.Snapshot,
                            relocationId
                        )
                    )
                    {
                        ZLinkAuthoritySnapshot? preserved = null;
                        try
                        {
                            preserved = await precommit
                                .TryPreserveSourceAsync(
                                    authorityKey,
                                    captured.Snapshot,
                                    relocationId,
                                    token
                                )
                                .ConfigureAwait(false);
                        }
                        catch (Exception error)
                            when (ZLinkLocationStoreFailure.IsIndeterminate(error, token))
                        {
                            //  Indeterminate Preserve: the next read decides.
                        }
                        sourcePreserved = preserved is not null;
                        stopDeadline.ThrowIfCancellationRequested();
                        if (preserved is not null)
                            return new(ZLinkSourceSettlement.SourcePreserved, preserved);
                    }
                    await Task.Delay(interval.Next(), clock, stopDeadline).ConfigureAwait(false);
                    continue;
                }
                Task? wake = null;
                TimeSpan wait;
                if (missingObservedAt is { } missingAt)
                {
                    if (sourceMembership is not { } membership)
                        return new(ZLinkSourceSettlement.SourceLeaseExpired, null);

                    var leaseDeadline = await membership
                        .OwnerAdmissionDeadline()
                        .ConfigureAwait(false);
                    var evidenceDeadline =
                        leaseDeadline is { } lease && lease < restoreDeadline
                            ? lease
                            : restoreDeadline;
                    var now = clock.GetElapsedTime(0);
                    // Sample the registry on its lane after sampling time, so an
                    // already-received notice cannot lose to the deadline check.
                    var receipt = await membership.ObserveReceipt().ConfigureAwait(false);
                    stopDeadline.ThrowIfCancellationRequested();
                    wake = receipt is { IsCompleted: false } ? receipt : null;
                    if (
                        receipt is { IsCompletedSuccessfully: true }
                        && await receipt.ConfigureAwait(false) is { } arrived
                        && submittedGeneration != 0
                        && arrived.Key == membership.Notice.Key
                        && arrived.Key.Sender == target.Rid
                        && arrived.Key.Generation == target.LifecycleGeneration
                        && arrived.Key.Actor.ObjectGeneration == source.ObjectGeneration
                        && arrived.AuthorityOwnerGeneration > source.AuthorityOwnerGeneration
                        && (arrived.ArrivedAt <= missingAt || arrived.ArrivedAt < evidenceDeadline)
                    )
                        return new(ZLinkSourceSettlement.TargetCommitted, null);

                    if (now >= evidenceDeadline)
                        return new(ZLinkSourceSettlement.SourceLeaseExpired, null);
                    wait = evidenceDeadline - clock.GetElapsedTime(0);
                    if (wait <= TimeSpan.Zero)
                        continue;
                }
                else
                {
                    if (submitBoundary is not null)
                    {
                        var route = observeRoute();
                        if (
                            route.ReadyGeneration != 0
                            && route.SelectedGeneration != submittedGeneration
                        )
                        {
                            submittedGeneration = route.ReadyGeneration;
                            await submitBoundary(attempt.Token).ConfigureAwait(false);
                            interval.Reset();
                        }
                        wake = route.Changed;
                    }
                    wait = interval.Next();
                }

                var poll = Task.Delay(
                    wait,
                    clock,
                    missingObservedAt is null ? attempt.Token : stopDeadline
                );
                await Task.WhenAny(poll, wake ?? poll).ConfigureAwait(false);
            }
        }
        catch (Exception error) when (stopDeadline.IsCancellationRequested)
        {
            throw ZLinkAuthorityUnsettledAtStopException.ClassifyStopFailure(
                sourcePreserved,
                error
            );
        }
    }

    /// <summary>
    /// Relocation flow §4.4: submits the whole pre-boundary relay batch, then
    /// the cutover, on the ordered connection. The submit terminal is neither
    /// success nor failure of the relocation. Only a new selected route
    /// makes the settlement submit the whole batch again.
    /// </summary>
    internal static async ValueTask SubmitBoundaryAsync(
        IZLinkBackendCanonicalRelocation canonical,
        RoutingId targetRid,
        IReadOnlyList<ZLinkServiceWireCodec.RelocationDataRecord> data,
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
        CancellationToken cancellationToken,
        Action? cutoverTerminal = null
    )
    {
        try
        {
            foreach (var record in data)
                await canonical
                    .SendCanonicalRelocationDataAsync(targetRid, record, cancellationToken)
                    .ConfigureAwait(false);
            try
            {
                await canonical
                    .SendCanonicalRelocationCutoverAsync(targetRid, cutover, cancellationToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                cutoverTerminal?.Invoke();
            }
        }
        catch (Exception exception)
            when (exception is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.Unavailable }
                || ZLinkDurableRequest.CanReplay(exception, out _)
            )
        {
            // The selected-route observer owns the retransmission trigger.
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation brings settlement's Restore deadline forward.
        }
    }

    private async ValueTask CompleteCommittedSourceAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState,
        ZLinkBackendActorRef sourceRef,
        ZLinkActorAuthorityPayload sourceAuthority,
        ZLinkAuthoritySnapshot sourceSnapshot,
        ZLinkMeshNodeDescriptor target,
        int acceptedCount,
        ulong? targetAuthorityOwnerGeneration,
        CancellationToken cancellationToken
    )
    {
        var targetRef = new ZLinkBackendActorRef(
            target.Rid,
            actorState.ActorId,
            sourceRef.Generation
        );
        var trailing = actorState.Handoff.CutoverCaptureToMessageFollow(
            acceptedCount,
            sourceRef,
            targetRef,
            sourceAuthority.MeshName,
            sourceAuthority.NodeGeneration,
            target.LifecycleGeneration,
            sourceSnapshot.AuthorityOwnerGeneration,
            targetAuthorityOwnerGeneration,
            sourceAuthority.OwnerLeaseGeneration,
            checked((ulong)target.LeaseGeneration),
            registration.Locations.Options.MessageFollowDuration,
            registration.Locations.Options.RelocationCutoverWaitTimeout
        );
        var trailingDeliveries = runtime.RelayStandaloneActorRelocationTrailing(
            actorState,
            sourceRef,
            trailing
        );
        if (
            trailingDeliveries.Count != 0
            && (await Task.WhenAll(trailingDeliveries).ConfigureAwait(false)).Any(
                static delivered => !delivered
            )
        )
            throw new ZLinkRelocationDataLostException(
                $"Actor '{actorState.ActorId}' could not deliver its pre-cutover Message Follow backlog."
            );
        await runtime
            .CompleteStandaloneActorRelocationSourceAsync(
                actor,
                actorState,
                sourceRef,
                targetRef,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private bool IsTargetOwnerLeaseValid(ZLinkActorAuthorityPayload targetAuthority) =>
        IsOwnerLeaseValid(
            new ZLinkLocationOwnerToken(
                targetAuthority.OwnerId,
                checked((long)targetAuthority.OwnerLeaseGeneration)
            )
        );

    private bool IsOwnerLeaseValid(ZLinkAuthoritySnapshot owner) =>
        IsOwnerLeaseValid(new ZLinkLocationOwnerToken(owner.OwnerId, owner.OwnerLeaseGeneration));

    private bool IsOwnerLeaseValid(ZLinkLocationOwnerToken owner) =>
        runtime.LocationLifecycle?.IsOwnerLeaseValid(owner) == true;

    private static TimeSpan RemainingTimeout(TimeSpan deadline)
    {
        var remaining = deadline - Stopwatch.GetElapsedTime(0);
        return remaining > TimeSpan.Zero ? remaining : TimeSpan.FromTicks(1);
    }

    internal static ZLinkRelocationEnvelope CreateImmutableRoot(
        ZLinkAuthoritySnapshot sourceSnapshot,
        ZLinkActorAuthorityPayload sourceAuthority,
        ZLinkMeshNodeDescriptor target,
        Guid relocationId,
        ReadOnlyMemory<byte> applicationState,
        IReadOnlyList<ZLinkActorAcceptedRecord> acceptedRecords,
        ZLinkRemoteActorBoundSessionRoute boundSessionRoute,
        ZLinkActorRelocationRecoveryRecord? remoteJoinRecovery = null,
        ZLinkObjectMaintenancePolicyKind maintenancePolicy =
            ZLinkObjectMaintenancePolicyKind.Snapshot
    )
    {
        ArgumentNullException.ThrowIfNull(target);
        return CreateImmutableRoot(
            sourceSnapshot,
            sourceAuthority,
            new ZLinkStandaloneActorRelocationDestination(
                target.EntrySpotId
                    ?? throw new ArgumentException(
                        "The target Entry Spot id is required.",
                        nameof(target)
                    ),
                target.LifecycleGeneration,
                ZLinkSpotKind.Entry,
                target.Rid,
                target.LifecycleGeneration,
                target.MeshName,
                new ZLinkLocationOwnerToken(target.OwnerId, target.LeaseGeneration)
            ),
            relocationId,
            applicationState,
            acceptedRecords,
            boundSessionRoute,
            remoteJoinRecovery,
            maintenancePolicy
        );
    }

    private static ZLinkObjectMaintenancePolicyKind ToMaintenancePolicy(int policyKind) =>
        policyKind switch
        {
            1 => ZLinkObjectMaintenancePolicyKind.Recreate,
            2 => ZLinkObjectMaintenancePolicyKind.Snapshot,
            _ => throw new ZLinkConfigurationException(
                $"Unknown Actor relocation policy kind '{policyKind}'."
            ),
        };

    internal static ZLinkRelocationEnvelope CreateImmutableRoot(
        ZLinkAuthoritySnapshot sourceSnapshot,
        ZLinkActorAuthorityPayload sourceAuthority,
        ZLinkStandaloneActorRelocationDestination destination,
        Guid relocationId,
        ReadOnlyMemory<byte> applicationState,
        IReadOnlyList<ZLinkActorAcceptedRecord> acceptedRecords,
        ZLinkRemoteActorBoundSessionRoute boundSessionRoute,
        ZLinkActorRelocationRecoveryRecord? remoteJoinRecovery = null,
        ZLinkObjectMaintenancePolicyKind maintenancePolicy =
            ZLinkObjectMaintenancePolicyKind.Snapshot
    )
    {
        ArgumentNullException.ThrowIfNull(sourceSnapshot);
        ArgumentNullException.ThrowIfNull(sourceAuthority);
        if (
            relocationId == Guid.Empty
            || sourceSnapshot.ObjectGeneration == 0
            || sourceSnapshot.AuthorityOwnerGeneration == 0
            || sourceSnapshot.OwnerLeaseGeneration <= 0
            || sourceSnapshot.OwnerId != sourceAuthority.OwnerId
            || checked((ulong)sourceSnapshot.OwnerLeaseGeneration)
                != sourceAuthority.OwnerLeaseGeneration
            || sourceSnapshot.Allocation.Descriptor.Rid != sourceAuthority.NodeRid
            || sourceSnapshot.Allocation.DescriptorLifecycleGeneration
                != sourceAuthority.NodeGeneration
            || destination.NodeLifecycleGeneration == 0
            || destination.SpotObjectGeneration == 0
            || destination.Owner.LeaseGeneration <= 0
            || string.IsNullOrWhiteSpace(destination.Owner.OwnerId)
            || string.IsNullOrWhiteSpace(destination.SpotId)
            || string.IsNullOrWhiteSpace(destination.MeshName)
            || destination.SpotKind is not (ZLinkSpotKind.Entry or ZLinkSpotKind.User)
        )
            throw new ArgumentOutOfRangeException(nameof(relocationId));

        var targetAuthority = PlanTargetAuthority(sourceAuthority, destination);
        var targetAuthorityPayload = ZLinkActorAuthorityPayloadCodec.Encode(targetAuthority);
        var sourceFence = new ZLinkServiceWireCodec.RequestSourceFence(
            sourceSnapshot.OwnerId,
            checked((ulong)sourceSnapshot.OwnerLeaseGeneration),
            sourceAuthority.NodeRid,
            sourceAuthority.NodeGeneration
        );
        var sourceActor = new ZLinkBackendActorRef(
            sourceAuthority.NodeRid,
            sourceAuthority.ActorId,
            sourceSnapshot.ObjectGeneration
        );
        var recovery = ZLinkCanonicalParticipantRecoveryCodec.Encode(
            new ZLinkCanonicalParticipantRecovery(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(sourceAuthority.ActorId),
                ZLinkPlacementObjectKind.Actor,
                sourceSnapshot.ObjectGeneration,
                sourceSnapshot.AuthorityOwnerGeneration,
                sourceSnapshot.StoreVersion,
                sourceAuthority.StableType,
                targetAuthorityPayload,
                ZLinkActorRelocationSourceFenceCodec.Encode(
                    new ZLinkActorRelocationSourceFence(
                        sourceFence.OwnerId,
                        sourceFence.LeaseGeneration,
                        sourceFence.NodeRid,
                        sourceFence.NodeGeneration
                    )
                ),
                ReadOnlyMemory<byte>.Empty,
                maintenancePolicy
            )
        );
        var savedWork = new List<ZLinkRelocationQueuedJob>();
        if (remoteJoinRecovery is not null)
        {
            if (
                remoteJoinRecovery.Request.ActorNodeGeneration != sourceFence.NodeGeneration
                || remoteJoinRecovery.Request.RelocationCoordinatorOwnerId != sourceFence.OwnerId
                || remoteJoinRecovery.Request.RelocationCoordinatorLeaseGeneration
                    != sourceFence.LeaseGeneration
                || !remoteJoinRecovery
                    .Request.SourceNodeRid.AsSpan()
                    .SequenceEqual(sourceFence.NodeRid.ToBytes())
            )
                throw DataLost(
                    "Actor Join recovery source fence does not match its frozen record."
                );
            savedWork.Add(new(1, ZLinkActorRemoteJoinRecoveryCodec.Create(remoteJoinRecovery)));
        }
        savedWork.AddRange(
            acceptedRecords
                .OrderBy(static accepted => accepted.Frame.ArrivalIndex)
                .Select(
                    (accepted, index) =>
                        new ZLinkRelocationQueuedJob(
                            checked((ulong)index + (remoteJoinRecovery is null ? 1UL : 2UL)),
                            ZLinkCanonicalActorAcceptedJournal.Encode(accepted, sourceActor)
                        )
                )
        );
        var participant = new ZLinkRelocationParticipantEnvelope(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(sourceAuthority.ActorId),
            ZLinkPlacementObjectKind.Actor,
            sourceSnapshot.ObjectGeneration,
            sourceSnapshot.AuthorityOwnerGeneration,
            applicationState,
            savedWork,
            [],
            RecoveryPayload: recovery
        )
        {
            CanonicalParticipantId = ZLinkCanonicalActorRelocationWriter.ParticipantId,
            SessionBinding = ZLinkSessionRelocationWire.CaptureBinding(boundSessionRoute),
        };
        var digest = Convert.FromHexString(
            sourceSnapshot.Relocation?.SourceInventorySha256
                ?? ZLinkDirectRelocationInventory.Digest(
                    participant.AuthorityKey,
                    sourceSnapshot.StoreVersion,
                    sourceSnapshot.Payload
                )
        );
        var relocationBytes = relocationId.ToByteArray(bigEndian: true);
        return new ZLinkRelocationEnvelope(
            relocationId,
            ZLinkAggregateInventory.RelocationFence(relocationId).AggregateGeneration,
            digest,
            [participant]
        )
        {
            CanonicalRelocationHigh = System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(
                relocationBytes.AsSpan(0, 8)
            ),
            CanonicalRelocationLow = System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(
                relocationBytes.AsSpan(8, 8)
            ),
        };
    }

    internal static ZLinkActorAuthorityPayload PlanTargetAuthority(
        ZLinkActorAuthorityPayload sourceAuthority,
        ZLinkStandaloneActorRelocationDestination destination
    ) =>
        sourceAuthority with
        {
            State = ZLinkActorAuthorityState.Ready,
            CurrentSpotId = destination.SpotId,
            CurrentSpotGeneration = destination.SpotObjectGeneration,
            CurrentSpotKind = destination.SpotKind,
            OwnerId = destination.Owner.OwnerId,
            OwnerLeaseGeneration = checked((ulong)destination.Owner.LeaseGeneration),
            MeshName = destination.MeshName,
            NodeRid = destination.NodeRid,
            NodeGeneration = destination.NodeLifecycleGeneration,
        };

    private static ZLinkStandaloneActorRelocationDestination ResolveDestination(
        ZLinkSpotActivation? sourceActivation,
        ZLinkMeshNodeDescriptor target
    )
    {
        ArgumentNullException.ThrowIfNull(target);
        if (sourceActivation is null)
            return new ZLinkStandaloneActorRelocationDestination(
                target.EntrySpotId
                    ?? throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "The target Entry Spot id is unavailable."
                    ),
                target.LifecycleGeneration,
                ZLinkSpotKind.Entry,
                target.Rid,
                target.LifecycleGeneration,
                target.MeshName,
                new ZLinkLocationOwnerToken(target.OwnerId, target.LeaseGeneration)
            );

        if (
            sourceActivation.ExecutionMode != ZLinkUserSpotExecutionMode.PerActor
            || sourceActivation.PerActorShellRelocationPlan is not { } plan
        )
            throw new InvalidOperationException(
                "Only a PerActor User Spot with a committed shell relocation plan "
                    + "can relocate member Actors independently."
            );
        if (
            target.Rid != plan.TargetNodeRid
            || target.LifecycleGeneration != plan.TargetNodeLifecycleGeneration
            || target.OwnerId != plan.TargetOwner.OwnerId
            || target.LeaseGeneration != plan.TargetOwner.LeaseGeneration
            || !StringComparer.Ordinal.Equals(target.MeshName, sourceActivation.MeshName)
        )
            throw DataLost(
                $"PerActor SPOT '{sourceActivation.SpotId}' Actor target "
                    + "does not match its committed shell relocation plan."
            );

        return new ZLinkStandaloneActorRelocationDestination(
            sourceActivation.SpotId,
            sourceActivation.ObjectGeneration,
            ZLinkSpotKind.User,
            plan.TargetNodeRid,
            plan.TargetNodeLifecycleGeneration,
            sourceActivation.MeshName,
            plan.TargetOwner
        );
    }

    private async ValueTask<ZLinkActorBoundSession?> SealSessionRouteAsync(
        ZLinkActorRuntimeState actorState,
        ZLinkActorBoundSession session,
        ZLinkSessionRelocationContext wireContext,
        ZLinkMeshNodeDescriptor target,
        CancellationToken cancellationToken
    )
    {
        var sourceRef =
            actorState.NativeActorRef
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorState.ActorId}' has no source reference."
            );
        var sessionNode = session.SessionNodeRid ?? sourceRef.NodeRid;
        var normalized = session with
        {
            SessionNodeRid = sessionNode,
            BindingGeneration = Math.Max(1, session.BindingGeneration),
            ObjectGeneration = sourceRef.Generation,
            AuthorityOwnerGeneration =
                session.AuthorityOwnerGeneration == 0
                    ? throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.InvalidOperation,
                        $"Actor '{actorState.ActorId}' session authority fence is empty."
                    )
                    : session.AuthorityOwnerGeneration,
        };
        var response = await runtime
            .SealSessionRelocationAsync(
                normalized.MeshName.Value,
                sessionNode,
                ZLinkSessionRelocationWire.CreateSeal(
                    actorState.ActorId,
                    sourceRef.NodeRid,
                    normalized,
                    wireContext,
                    target.Rid,
                    target.LifecycleGeneration
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (response.SealResult == Pb.SessionSealResult.BindingAbsent)
            return null;
        actorState.BindSession(
            normalized.SessionNodeRid,
            normalized.SessionRid,
            normalized.BindingToken,
            normalized.BindingGeneration,
            normalized.ObjectGeneration,
            normalized.AuthorityOwnerGeneration,
            normalized.MeshName,
            normalized.TargetNodeGeneration,
            normalized.OwnerLeaseGeneration,
            normalized.SessionOwnerNodeGeneration,
            normalized.AcceptedHighWater,
            normalized.SessionOwnerId,
            normalized.SessionOwnerLeaseGeneration
        );
        return normalized;
    }

    private async ValueTask AbortSessionRouteBestEffortAsync(
        string actorId,
        ZLinkActorBoundSession session,
        ZLinkSessionRelocationContext wireContext,
        CancellationToken cancellationToken
    )
    {
        try
        {
            var sessionNode = session.SessionNodeRid!.Value;
            await runtime
                .RouteSessionRelocationAsync(
                    session.MeshName.Value,
                    sessionNode,
                    ZLinkSessionRelocationWire.CreateAbort(actorId, session, wireContext),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            // A disconnected or replaced exact binding owns its own cleanup.
            runtime.ErrorSink.ReportRuntimeTaskException(
                nameof(AbortSessionRouteBestEffortAsync),
                exception
            );
        }
    }

    private static ZLinkRemoteActorBoundSessionRoute ToRemoteRoute(
        ZLinkActorBoundSession session
    ) =>
        new(
            session.SessionNodeRid,
            session.SessionRid,
            session.BindingToken,
            session.BindingGeneration,
            session.ObjectGeneration,
            session.AuthorityOwnerGeneration,
            session.MeshName.Value,
            session.TargetNodeGeneration,
            session.OwnerLeaseGeneration,
            session.SessionOwnerNodeGeneration,
            session.AcceptedHighWater,
            session.SessionOwnerId,
            session.SessionOwnerLeaseGeneration
        );

    private static void ValidateRelocationStateBound(string actorId, byte[] state)
    {
        if (state.Length > ZLinkRemoteActorJoinPackets.SnapshotApplicationStateReservationBytes)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                $"Actor '{actorId}' relocation state exceeds 64 MiB."
            );
    }

    internal static ZLinkServiceWireCodec.RelocationPrepareRecord CreatePrepare(
        ZLinkAuthoritySnapshot sourceSnapshot,
        ZLinkActorAuthorityPayload sourceAuthority,
        ZLinkMeshNodeDescriptor target,
        ZLinkRelocationEnvelope envelope,
        ZLinkRelocationTransferPayload payload,
        long applicationVersion,
        DateTimeOffset absoluteDeadline
    )
    {
        var relocationId = ToWireId(envelope.AggregateId);
        return new ZLinkServiceWireCodec.RelocationPrepareRecord(
            relocationId,
            InitialTargetAttemptGeneration,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                sourceSnapshot.OwnerId,
                checked((ulong)sourceSnapshot.OwnerLeaseGeneration),
                sourceAuthority.NodeRid,
                sourceAuthority.NodeGeneration,
                sourceSnapshot.StoreVersion
            ),
            new ZLinkServiceWireCodec.RelocationTargetRecord(
                target.Rid,
                target.LifecycleGeneration,
                target.OwnerId,
                checked((ulong)target.LeaseGeneration)
            ),
            ZLinkRelocationRole.Source,
            new ZLinkServiceWireCodec.RelocationObjectRecord(
                1,
                string.Empty,
                sourceAuthority.ActorId,
                sourceSnapshot.ObjectGeneration,
                sourceSnapshot.AuthorityOwnerGeneration
            ),
            sourceAuthority.NodeRid,
            sourceAuthority.NodeGeneration,
            checked((ulong)payload.TotalLength),
            checked((uint)payload.ChunkCount),
            payload.ChecksumCrc32c,
            checked((ulong)applicationVersion),
            checked((ulong)absoluteDeadline.ToUnixTimeMilliseconds())
        );
    }

    private static ZLinkServiceWireCodec.RelocationWireId ToWireId(Guid value)
    {
        var id = value.ToByteArray(bigEndian: true);
        return new ZLinkServiceWireCodec.RelocationWireId(
            System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(id.AsSpan(0, 8)),
            System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(id.AsSpan(8, 8))
        );
    }

    internal ValueTask<Func<ValueTask>?> ClaimJoinPreparationAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        Func<TimeProvider, TimeSpan> captureArrival
    ) => runtime.ClaimCanonicalRoutedActorJoinRestoreAsync(prepare, captureArrival);

    internal async ValueTask StageTargetAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationEnvelope envelope,
        RoutingId authenticatedSourceNodeRid,
        CancellationToken cancellationToken,
        ZLinkTargetPreparation? claim = null
    )
    {
        await SweepCompletedTargetAbortsAsync().ConfigureAwait(false);
        var key = new AttemptKey(
            prepare.RelocationId.High,
            prepare.RelocationId.Low,
            prepare.TargetAttemptGeneration
        );
        using var lease = AcquireTargetAttempt(key);
        using var stagingCancellation = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            runtime.ForceStopToken
        );
        if (
            envelope.Participants.Count == 1
            && ZLinkActorRemoteJoinRecoverySavedWork.TryReadUnique(
                envelope.Participants[0],
                out _,
                out var routedJoinRecovery
            )
        )
            lease.Slot.ObserveRoutedJoinPreparation(routedJoinRecovery.Request);
        // Keep the last stored fence across local replacement until the slot owns it.
        TargetStage? unpublished = null;
        try
        {
            await lease
                .Slot.RunAsync(async () =>
                    await StageTargetCoreAsync(
                            lease.Slot,
                            prepare,
                            envelope,
                            authenticatedSourceNodeRid,
                            stagingCancellation.Token,
                            stage => unpublished = stage,
                            claim
                        )
                        .ConfigureAwait(false)
                )
                .ConfigureAwait(false);
        }
        catch
        {
            if (unpublished is { } orphan)
                TryRunTargetDiscard(async stop =>
                {
                    await SettleTargetAbortAsync(orphan, stop).ConfigureAwait(false);
                });
            throw;
        }
        finally
        {
            CloseTargetAttemptIfEmpty(key, lease.Slot);
        }
    }

    internal async ValueTask AppendTargetDataAsync(
        ZLinkServiceWireCodec.RelocationDataRecord data,
        RoutingId authenticatedSourceNodeRid,
        CancellationToken cancellationToken
    )
    {
        var key = new AttemptKey(
            data.RelocationId.High,
            data.RelocationId.Low,
            data.TargetAttemptGeneration
        );
        if (!TryAcquireTargetAttempt(key, out var lease))
            throw DataLost("Standalone Actor relocation data has no prepared target.");
        using var attemptLease = lease;
        try
        {
            await lease
                .Slot.RunAsync(() =>
                {
                    if (lease.Slot.Stage is not { } stage)
                        throw DataLost("Standalone Actor relocation data has no prepared target.");
                    stage.ValidateData(data, authenticatedSourceNodeRid);
                    //  Relocation flow §4.4: each relay record is kept as its
                    //  own received record; it is staged only after the
                    //  cutover verifies the boundary batch.
                    stage.ReceiveRelayRecord(data.FrozenRecord);
                    return ValueTask.CompletedTask;
                })
                .ConfigureAwait(false);
        }
        finally
        {
            CloseTargetAttemptIfEmpty(key, lease.Slot);
        }
    }

    internal async ValueTask CutoverTargetAsync(
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
        RoutingId authenticatedSourceNodeRid,
        CancellationToken cancellationToken
    )
    {
        var key = new AttemptKey(
            cutover.RelocationId.High,
            cutover.RelocationId.Low,
            cutover.TargetAttemptGeneration
        );
        if (!TryAcquireTargetAttempt(key, out var lease))
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"late_cutover object=actor reason=no_prepared_target relocation={cutover.RelocationId.High:x16}{cutover.RelocationId.Low:x16} actor={cutover.Object.ObjectId} attempt={cutover.TargetAttemptGeneration}"
            );
            return;
        }
        using var attemptLease = lease;
        using var cutoverCancellation = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            runtime.ForceStopToken
        );
        var cutoverToken = cutoverCancellation.Token;
        try
        {
            await lease
                .Slot.RunAsync(async () =>
                {
                    if (lease.Slot.Stage is not { } stage)
                    {
                        ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"late_cutover object=actor reason=no_prepared_target relocation={cutover.RelocationId.High:x16}{cutover.RelocationId.Low:x16} actor={cutover.Object.ObjectId} attempt={cutover.TargetAttemptGeneration}"
                        );
                        return;
                    }
                    if (EndUnverifiedTarget(key, lease.Slot, fenceSettled: false))
                        return;
                    stage.ValidateCutover(cutover, authenticatedSourceNodeRid);
                    if (stage.AuthorityPublished)
                    {
                        ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"late_cutover object=actor reason=already_committed"
                        );
                        await ReconcilePublishedTargetOnLaneAsync(
                                key,
                                lease.Slot,
                                stage,
                                cutoverToken
                            )
                            .ConfigureAwait(false);
                        return;
                    }
                    //  Relocation flow §4.5: the target CAS runs only after the
                    //  received cutover verifies the whole boundary batch;
                    //  only then are its records staged, in receive order.
                    foreach (var record in stage.TakeVerifiedBoundary(cutover))
                    {
                        var frame = ZLinkCanonicalActorAcceptedJournal
                            .Decode(record, stage.NextArrivalIndex)
                            .Frame;
                        if (stage.RemoteJoinRequest is not null)
                            stage.ActorState.Handoff.AppendPreparedImport(
                                stage.Envelope.AggregateId.ToString("N"),
                                [frame]
                            );
                        else
                            stage.ActorState.Handoff.AppendCanonicalMaintenanceImport(
                                stage.Envelope.AggregateId.ToString("N"),
                                [frame]
                            );
                        stage.Append(frame);
                    }

                    var store =
                        registration.Locations.ResolveStore()
                        ?? throw new ZLinkConfigurationException(
                            "Location Store is not registered."
                        );
                    var read = await store
                        .ReadAuthorityAsync(stage.Participant.AuthorityKey, cutoverToken)
                        .ConfigureAwait(false);
                    if (read is not ZLinkAuthorityReadResult.Found found)
                        throw DataLost(
                            "Standalone Actor target cutover lost its source authority."
                        );
                    var committed = found.Snapshot;
                    if (
                        !ZLinkStandaloneActorRelocationTakeoverCoordinator.IsCurrentAttempt(
                            committed,
                            stage.Envelope.AggregateId,
                            stage.Prepare.TargetAttemptGeneration,
                            stage.TargetAuthority
                        )
                    )
                    {
                        try
                        {
                            var acceptedReplies = stage
                                .AcceptedFrames.Where(frame => frame.RelocationReplyRouteId != 0)
                                .Select(frame =>
                                    ZLinkFrameworkRuntime.CreateAcceptedRelocationReply(
                                        stage.Participant.AuthorityKey,
                                        frame.RouteContext.OperationId,
                                        frame.RelocationReplyRouteId,
                                        frame.RequestSource
                                            ?? throw DataLost(
                                                "Accepted request source fence is missing."
                                            )
                                    )
                                )
                                .ToArray();
                            committed =
                                await new ZLinkStandaloneActorRelocationPrecommitCoordinator(store)
                                    .CommitTargetAsync(
                                        found.Snapshot,
                                        stage.Envelope,
                                        stage.Prepare,
                                        stage.TargetAuthority,
                                        () => IsTargetOwnerLeaseValid(stage.TargetAuthority),
                                        registration.Locations.Options.PollingInterval,
                                        cutoverToken,
                                        acceptedReplies
                                    )
                                    .ConfigureAwait(false);
                        }
                        catch (Exception failure)
                            when ((
                                    failure
                                    is ZLinkRelocationReplyBatchLimitException
                                        or ZLinkFrameworkException
                                        {
                                            Kind: ZLinkFrameworkErrorKind.NotFound
                                                or ZLinkFrameworkErrorKind.Unavailable,
                                        }
                                )
                                && stage.RemoteJoinRequest is not null
                                && stage.RemoteJoinRecovery is not null
                            )
                        {
                            await runtime
                                .DeliverFailedTransferredActorJoinAsync(
                                    stage.ActorState,
                                    ZLinkFrameworkRuntime.CreateCanonicalRoutedActorCompletion(
                                        stage.RemoteJoinRequest,
                                        stage.RemoteJoinRecovery.TargetSpotId,
                                        stage.RemoteJoinRecovery
                                    ),
                                    failure is ZLinkRelocationReplyBatchLimitException reservation
                                        ? reservation.ToFrameworkException()
                                        : failure,
                                    cutoverToken
                                )
                                .ConfigureAwait(false);
                            if (
                                stage.TryBeginSettledCleanup(() =>
                                    lease.Slot.TryRemoveStage(stage)
                                ) is
                                { } previousPhase
                            )
                                _ = RegisterTargetAbortLocked(
                                    key,
                                    lease.Slot,
                                    stage,
                                    previousPhase
                                );
                            return;
                        }
                        catch (Exception failure)
                            when (failure
                                    is ZLinkRelocationTargetSettledException
                                        or ZLinkRelocationReplyBatchLimitException
                            )
                        {
                            // The target fence settled or precommit reservation refused the move.
                            if (
                                stage.TryBeginSettledCleanup(() =>
                                    lease.Slot.TryRemoveStage(stage)
                                ) is
                                { } previousPhase
                            )
                                _ = RegisterTargetAbortLocked(
                                    key,
                                    lease.Slot,
                                    stage,
                                    previousPhase
                                );
                            if (failure is ZLinkRelocationReplyBatchLimitException reservation)
                                throw reservation.ToFrameworkException();
                            throw;
                        }
                    }

                    MarkAuthorityPublished(stage, committed);
                    //  Spec 25 §5: target-local S2 (CAS confirmed) → S3 (dispatch
                    //  open) resume interval for this unit.
                    var resumeStartedTimestamp = Stopwatch.GetTimestamp();
                    void RecordDispatchOpened() =>
                        ZLinkRuntimeMetrics.RecordRelocationTargetResume(
                            Stopwatch.GetElapsedTime(resumeStartedTimestamp),
                            "actor"
                        );
                    if (
                        stage.RemoteJoinRequest is { } remoteJoinRequest
                        && stage.RemoteJoinRecovery is { } remoteJoinRecovery
                    )
                    {
                        await CompleteDirectRemoteJoinTargetWithLifecycleAsync(
                                key,
                                lease.Slot,
                                stage,
                                remoteJoinRequest,
                                remoteJoinRecovery,
                                committed,
                                cutoverToken,
                                RecordDispatchOpened
                            )
                            .ConfigureAwait(false);
                    }
                    else
                    {
                        await ActivatePublishedTargetCoreAsync(stage, cutoverToken)
                            .ConfigureAwait(false);
                        await FinishTargetStageAsync(
                                key,
                                lease.Slot,
                                stage,
                                cutoverToken,
                                RecordDispatchOpened
                            )
                            .ConfigureAwait(false);
                    }
                })
                .ConfigureAwait(false);
        }
        finally
        {
            CloseTargetAttemptIfEmpty(key, lease.Slot);
        }
    }

    internal bool MarkTargetReadySubmitted(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    )
    {
        var key = new AttemptKey(
            prepare.RelocationId.High,
            prepare.RelocationId.Low,
            prepare.TargetAttemptGeneration
        );
        if (!TryAcquireTargetAttempt(key, out var lease))
            return false;
        using (lease)
        {
            if (lease.Slot.Stage is not { } stage)
                return false;
            stage.ValidateRetry(prepare, authenticatedSourceNodeRid);
            return stage.TryMarkReadySubmitted(() => ReferenceEquals(lease.Slot.Stage, stage));
        }
    }

    internal bool MarkTargetReadySubmissionFailed(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    )
    {
        var key = new AttemptKey(
            prepare.RelocationId.High,
            prepare.RelocationId.Low,
            prepare.TargetAttemptGeneration
        );
        if (!TryAcquireTargetAttempt(key, out var lease))
            return false;
        using (lease)
        {
            if (lease.Slot.Stage is not { } stage)
                return false;
            stage.ValidateRetry(prepare, authenticatedSourceNodeRid);
            return stage.TryMarkReadySubmissionFailed(() =>
                ReferenceEquals(lease.Slot.Stage, stage)
            );
        }
    }

    internal void ScheduleTargetCutoverWarning(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    ) =>
        runtime.RunDetached(
            "standalone-actor-cutover-warning",
            _ => new ValueTask(RunTargetCutoverWarningAsync(prepare))
        );

    /// <summary>
    /// Relocation flow §4.4: <c>RelocationCutoverWaitTimeout</c> is only a
    /// Warning threshold. The target records <c>cutover_timeout</c> and keeps
    /// waiting for the verified cutover or the authority settlement; it never
    /// starts the CAS or dispatch from this timer.
    /// </summary>
    private async Task RunTargetCutoverWarningAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    )
    {
        using var watcherCancellation = CancellationTokenSource.CreateLinkedTokenSource(
            runtime.ShutdownToken,
            runtime.ForceStopToken
        );
        var cancellationToken = watcherCancellation.Token;
        try
        {
            await Task.Delay(
                    registration.Locations.Options.RelocationCutoverWaitTimeout,
                    registration.TimeProvider,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }
        var key = new AttemptKey(
            prepare.RelocationId.High,
            prepare.RelocationId.Low,
            prepare.TargetAttemptGeneration
        );
        if (!TryAcquireTargetAttempt(key, out var lease))
            return;
        using (lease)
            if (lease.Slot.Stage is not { } stage || stage.AuthorityPublished)
                return;
        ZLinkFrameworkDebugLog.SpotDiscovery($"cutover_timeout object=actor");
        ZLinkRuntimeMetrics.RecordRelocationCutoverTimeout("actor");
        //  Location runtime §10: from here the target also reads its source
        //  fence. Only a confirmed source Preserve (the fence moved to another
        //  owner) or the end of the target's own lease discards the staging;
        //  elapsed time alone never does.
        var store =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        try
        {
            while (
                await WatchUnverifiedTargetOnceAsync(key, store, cancellationToken)
                    .ConfigureAwait(false)
            )
                await Task.Delay(
                        registration.Locations.Options.PollingInterval,
                        registration.TimeProvider,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (ZLinkRelocationDataLostException exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure("standalone-actor-target-fence", exception);
        }
    }

    /// <summary>
    /// One read of an unverified target's source fence. Returns whether the
    /// staging is still waiting for its cutover or authority settlement.
    /// </summary>
    private async ValueTask<bool> WatchUnverifiedTargetOnceAsync(
        AttemptKey key,
        IZLinkLocationRepository store,
        CancellationToken cancellationToken
    )
    {
        if (!TryAcquireTargetAttempt(key, out var lease))
            return false;
        using var attemptLease = lease;
        var waiting = false;
        try
        {
            await lease
                .Slot.RunAsync(async () =>
                {
                    if (lease.Slot.Stage is not { } stage || stage.AuthorityPublished)
                        return;
                    if (EndUnverifiedTarget(key, lease.Slot, fenceSettled: false))
                        return;
                    if (
                        IsTargetOwnerLeaseValid(stage.TargetAuthority)
                        && await ZLinkRelocationTargetFence
                            .ReadAsync(
                                store,
                                stage.Participant.AuthorityKey,
                                current =>
                                    ZLinkStandaloneActorRelocationPrecommitCoordinator.HoldsTargetCommitFence(
                                        current,
                                        stage.Envelope,
                                        stage.Prepare
                                    ),
                                current =>
                                    ZLinkAuthorityRelocation.MatchesCommittedTarget(
                                        current,
                                        stage.Envelope.AggregateId,
                                        stage.Prepare.TargetAttemptGeneration
                                    ),
                                cancellationToken
                            )
                            .ConfigureAwait(false) != ZLinkRelocationTargetFenceReading.FenceChanged
                    )
                    {
                        waiting = true;
                        return;
                    }
                    _ = EndUnverifiedTarget(key, lease.Slot, fenceSettled: true);
                })
                .ConfigureAwait(false);
        }
        finally
        {
            CloseTargetAttemptIfEmpty(key, lease.Slot);
        }
        return waiting;
    }

    internal async ValueTask SweepCompletedTargetAbortsAsync()
    {
        var cutoff = Stopwatch.GetElapsedTime(0) - TargetAbortRetention;
        foreach (var pair in _targetAttempts)
        {
            if (!TryAcquireTargetAttempt(pair.Key, pair.Value, out var lease))
                continue;
            using (lease)
            {
                //  Location runtime §10: an unpublished stage is never
                //  discarded because time passed; only its authority
                //  settlement or terminal target Spot discard ends it
                //  (WatchUnverifiedTargetOnceAsync, CutoverTargetAsync,
                //  DiscardLocationSpotAsync, AbortTargetAsync). Retention bounds
                //  only completed aborts.
                var removed = await pair
                    .Value.RunAsync(() =>
                        pair.Value.Abort is { } abort
                        && abort.IsCompleted
                        && abort.CreatedAt <= cutoff
                        && pair.Value.TryRemoveAbort(abort)
                    )
                    .ConfigureAwait(false);
                if (removed)
                    CloseTargetAttemptIfEmpty(pair.Key, pair.Value);
            }
        }
    }

    private async ValueTask StageTargetCoreAsync(
        AttemptSlot slot,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationEnvelope envelope,
        RoutingId authenticatedSourceNodeRid,
        CancellationToken cancellationToken,
        Action<TargetStage?> setUnpublished,
        ZLinkTargetPreparation? claim
    )
    {
        ValidatePrepare(prepare, authenticatedSourceNodeRid);
        var key = new AttemptKey(
            prepare.RelocationId.High,
            prepare.RelocationId.Low,
            prepare.TargetAttemptGeneration
        );
        if (slot.Abort is { } abort)
        {
            abort.Stage.ValidateRetry(prepare, authenticatedSourceNodeRid);
            if (!abort.IsCompleted || !slot.TryRemoveAbort(abort))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "Standalone Actor target cleanup is still in progress.",
                    retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
                );
        }
        if (slot.Stage is { } existing)
        {
            existing.ValidateRetry(prepare, authenticatedSourceNodeRid);
            existing.BeginReadySubmission();
            return;
        }

        //  Spec 28 §4.3: the payload arrived over relocationState chunks on
        //  this connection and was assembled and checksum-verified before the
        //  staging call — the Relocation Store holds no handoff payload.
        var participant =
            envelope.Participants.SingleOrDefault()
            ?? throw DataLost("Standalone Actor relocation must contain one participant.");
        // Canonical Node writers identify the sole Actor participant by its
        // object id.  .NET location APIs use the canonical actor authority
        // key, so normalize that transport spelling before every store fence
        // and target-progress operation below.
        if (StringComparer.Ordinal.Equals(participant.AuthorityKey.Value, prepare.Object.ObjectId))
        {
            participant = participant with
            {
                AuthorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(
                    prepare.Object.ObjectId
                ),
            };
            envelope = envelope with { Participants = [participant] };
        }
        ZLinkCanonicalParticipantRecovery recovery;
        ZLinkActorRelocationSourceFence sourceFence;
        ZLinkActorRelocationRecoveryRecord? remoteJoinRecovery = null;
        try
        {
            recovery = ZLinkCanonicalParticipantRecoveryCodec.Decode(
                participant.RecoveryPayload.Span
            );
            sourceFence = ZLinkActorRelocationSourceFenceCodec.Decode(
                recovery.MembershipMutation.Span
            );
            if (!recovery.OperationRecovery.IsEmpty)
                remoteJoinRecovery = ZLinkActorRemoteJoinRecoveryCodec.Decode(
                    recovery.OperationRecovery.Span
                );
        }
        // The canonical kind-1 state body deliberately has no ZLRP field.
        // Decoding that empty legacy field fails at its first read with
        // EndOfStreamException, while malformed non-empty records report
        // InvalidDataException.  Both cases may be the saved-work migration.
        catch (Exception error) when (error is InvalidDataException or EndOfStreamException)
        {
            if (
                ZLinkActorRemoteJoinRecoverySavedWork.TryReadUnique(
                    participant,
                    out sourceFence,
                    out var savedRecovery
                )
            )
            {
                remoteJoinRecovery = savedRecovery;
                var store =
                    registration.Locations.ResolveStore()
                    ?? throw new ZLinkConfigurationException(
                        "Standalone Actor relocation requires a Location Store."
                    );
                var source = await store
                    .ReadAuthorityAsync(participant.AuthorityKey, cancellationToken)
                    .ConfigureAwait(false);
                if (
                    source is not ZLinkAuthorityReadResult.Found found
                    || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                        found.Snapshot.Payload.Span,
                        out var sourceAuthority
                    )
                )
                    throw DataLost(
                        "Standalone Actor routed-join recovery source authority is unavailable."
                    );
                var target = sourceAuthority with
                {
                    State = ZLinkActorAuthorityState.Ready,
                    CurrentSpotId = savedRecovery.TargetSpotId,
                    CurrentSpotGeneration = savedRecovery.TargetSpotGeneration,
                    CurrentSpotKind = StringComparer.Ordinal.Equals(
                        savedRecovery.TargetSpotId,
                        runtime
                            .GetSpotNodeRuntime(sourceAuthority.MeshName, prepare.Target.NodeRid)
                            .EntrySpotId
                    )
                        ? ZLinkSpotKind.Entry
                        : ZLinkSpotKind.User,
                    OwnerId = prepare.Target.OwnerId,
                    OwnerLeaseGeneration = prepare.Target.OwnerLeaseGeneration,
                    NodeRid = prepare.Target.NodeRid,
                    NodeGeneration = prepare.Target.NodeGeneration,
                };
                var targetAuthorityPayload = ZLinkActorAuthorityPayloadCodec.Encode(target);
                recovery = new ZLinkCanonicalParticipantRecovery(
                    participant.AuthorityKey,
                    participant.ObjectKind,
                    participant.ObjectGeneration,
                    participant.AuthorityOwnerGeneration,
                    found.Snapshot.StoreVersion,
                    sourceAuthority.StableType,
                    targetAuthorityPayload,
                    ZLinkActorRelocationSourceFenceCodec.Encode(sourceFence),
                    ReadOnlyMemory<byte>.Empty,
                    ZLinkObjectMaintenancePolicyKind.Snapshot
                );
            }
            else if (participant.RecoveryPayload.IsEmpty)
            {
                var store =
                    registration.Locations.ResolveStore()
                    ?? throw new ZLinkConfigurationException(
                        "Standalone Actor relocation requires a Location Store."
                    );
                var source = await store
                    .ReadAuthorityAsync(participant.AuthorityKey, cancellationToken)
                    .ConfigureAwait(false);
                if (
                    source is not ZLinkAuthorityReadResult.Found found
                    || string.IsNullOrWhiteSpace(found.Snapshot.Allocation.StableType)
                    || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                        found.Snapshot.Payload.Span,
                        out var membership
                    )
                )
                    throw DataLost(
                        "Standalone Actor canonical recovery source authority is unavailable."
                    );
                var stableType = found.Snapshot.Allocation.StableType;
                if (
                    membership.ActorId != prepare.Object.ObjectId
                    || membership.StableType != stableType
                )
                    throw DataLost(
                        "Standalone Actor canonical recovery source identity does not match its authority."
                    );
                sourceFence = new ZLinkActorRelocationSourceFence(
                    prepare.Coordinator.OwnerId,
                    prepare.Coordinator.LeaseGeneration,
                    prepare.SourceNodeRid,
                    prepare.SourceNodeGeneration
                );
                var entry = membership.CurrentSpotKind == ZLinkSpotKind.Entry;
                var targetNode = runtime.GetSpotNodeRuntime(
                    membership.MeshName,
                    prepare.Target.NodeRid
                );
                var target = membership with
                {
                    State = ZLinkActorAuthorityState.Ready,
                    CurrentSpotId = entry ? targetNode.EntrySpotId : membership.CurrentSpotId,
                    CurrentSpotGeneration = entry
                        ? prepare.Target.NodeGeneration
                        : membership.CurrentSpotGeneration,
                    OwnerId = prepare.Target.OwnerId,
                    OwnerLeaseGeneration = prepare.Target.OwnerLeaseGeneration,
                    MeshName = targetNode.Node.MeshStatus().MeshName,
                    NodeRid = prepare.Target.NodeRid,
                    NodeGeneration = prepare.Target.NodeGeneration,
                };
                var targetAuthorityPayload = ZLinkActorAuthorityPayloadCodec.Encode(target);
                recovery = new ZLinkCanonicalParticipantRecovery(
                    participant.AuthorityKey,
                    participant.ObjectKind,
                    participant.ObjectGeneration,
                    participant.AuthorityOwnerGeneration,
                    found.Snapshot.StoreVersion,
                    stableType,
                    targetAuthorityPayload,
                    ZLinkActorRelocationSourceFenceCodec.Encode(sourceFence),
                    ReadOnlyMemory<byte>.Empty,
                    ZLinkObjectMaintenancePolicyKind.Snapshot
                );
            }
            else
            {
                throw;
            }
        }
        var authorityStore =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var authority = await authorityStore
            .ReadAuthorityAsync(participant.AuthorityKey, cancellationToken)
            .ConfigureAwait(false);
        if (
            authority is not ZLinkAuthorityReadResult.Found current
            || !ZLinkStandaloneActorRelocationPrecommitCoordinator.HoldsTargetCommitFence(
                current.Snapshot,
                envelope,
                prepare,
                acceptReplacement: true
            )
        )
        {
            if (
                authority
                    is ZLinkAuthorityReadResult.Found
                    {
                        Snapshot.Relocation: { Phase: Pb.RelocationPhase.Prepared } progress,
                    }
                && progress.RelocationId == envelope.AggregateId
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.AlreadyExists,
                    "The Actor representative authority has a different target attempt."
                );
            throw new ZLinkRelocationTargetSettledException(
                "Standalone Actor PREPARE no longer holds its expected source fence."
            );
        }

        var effectiveTargetAuthorityOwnerGeneration =
            remoteJoinRecovery?.TargetAuthorityOwnerGeneration
            ?? participant.AuthorityOwnerGeneration;
        if (
            ToWireId(envelope.AggregateId) != prepare.RelocationId
            || envelope.AggregateGeneration
                != ZLinkAggregateInventory.RelocationFence(envelope.AggregateId).AggregateGeneration
            || participant.ObjectKind != ZLinkPlacementObjectKind.Actor
            || recovery.ObjectKind != ZLinkPlacementObjectKind.Actor
            || recovery.AuthorityKey != participant.AuthorityKey
            || recovery.ObjectGeneration != participant.ObjectGeneration
            || recovery.AuthorityOwnerGeneration != participant.AuthorityOwnerGeneration
            || ZLinkActorAuthorityPayloadCodec.AuthorityKey(prepare.Object.ObjectId)
                != recovery.AuthorityKey
            || prepare.Object.ObjectGeneration != participant.ObjectGeneration
            || prepare.Object.ExpectedAuthorityOwnerGeneration
                != participant.AuthorityOwnerGeneration
            || !ZLinkActorRelocationAuthorityPayloadCodec.TryDecodeTargetAuthority(
                recovery.AuthorityPayload.Span,
                envelope.AggregateId,
                out var targetAuthority
            )
            || targetAuthority.ActorId != prepare.Object.ObjectId
            || targetAuthority.StableType != recovery.StableType
            || targetAuthority.NodeRid != prepare.Target.NodeRid
            || targetAuthority.NodeGeneration != prepare.Target.NodeGeneration
            || targetAuthority.OwnerId != prepare.Target.OwnerId
            || targetAuthority.OwnerLeaseGeneration != prepare.Target.OwnerLeaseGeneration
        )
            throw DataLost("Standalone Actor relocation root does not match command 40.");
        if (
            effectiveTargetAuthorityOwnerGeneration is 0 or > long.MaxValue
            || effectiveTargetAuthorityOwnerGeneration < participant.AuthorityOwnerGeneration
        )
            throw DataLost(
                "Standalone Actor reservation returned an invalid target authority generation."
            );

        var precommit = new ZLinkStandaloneActorRelocationPrecommitCoordinator(authorityStore);
        ZLinkStandaloneActorRelocationPrecommitCoordinator.VerifyCapturedInventory(
            current.Snapshot,
            participant.AuthorityKey,
            prepare.Coordinator.ExpectedAuthorityStoreVersion
        );

        if (
            current.Snapshot.Relocation?.Target is { } previous
            && previous.AttemptGeneration != prepare.TargetAttemptGeneration
        )
        {
            await DiscardSupersededTargetAsync(
                    new(
                        prepare.RelocationId.High,
                        prepare.RelocationId.Low,
                        previous.AttemptGeneration
                    ),
                    setUnpublished,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        var node = runtime.GetSpotNodeRuntime(targetAuthority.MeshName, prepare.Target.NodeRid);
        var targetActivation = remoteJoinRecovery is null
            ? ResolveTargetMembership(node, targetAuthority)
            : null;
        if (
            !node.Registration.ActorRelocations.TryGetValue(recovery.StableType, out var relocation)
            || relocation.PolicyKind == 0
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                $"Actor type '{recovery.StableType}' relocation is not registered on the target."
            );

        var frames = DecodeAcceptedRecords(participant.AcceptedJobs)
            .Select(static accepted => accepted.Frame)
            .ToArray();
        ZLinkRemoteActorJoinRequest? remoteJoinRequest = null;
        if (remoteJoinRecovery is not null)
        {
            //  Direct transfer keeps the durable "pending" sentinel: no
            //  immutable store root exists for the handoff payload anymore.
            var candidate = remoteJoinRecovery.Request with
            {
                RelocationAggregateId = envelope.AggregateId,
                RelocationAggregateGeneration = envelope.AggregateGeneration,
                // The direct relocation-envelope-v1 logical stream carries no
                // provider inventory envelope.  Its decoded digest is the
                // pending sentinel; ZLinkActorRelocationRoot reconstructs the
                // derived digest from frozen recovery before using the root.
                RelocationInventoryDigest = envelope.InventoryDigest.ToArray(),
                HandoffFrames = [],
            };
            remoteJoinRequest = ZLinkActorRelocationRoot.WithDurableFrames(
                candidate,
                ZLinkActorRelocationRoot.Load(candidate, envelope)
            );
        }

        if (remoteJoinRequest is not null)
            await runtime
                .ValidateCanonicalRoutedActorJoinRestoreAsync(
                    remoteJoinRecovery!.TargetSpotId,
                    remoteJoinRequest,
                    prepare
                )
                .ConfigureAwait(false);

        // The relocation unit holds one activation admission from receipt until its target
        // commit or abort (MeshNode §5.1).
        var admission = node.ActivationAdmission.Acquire(
            $"ACTOR '{targetAuthority.ActorId}' relocation"
        );
        var actorState = actorSessions.GetOrCreateState(targetAuthority.ActorId);
        var preparedTransfer = false;
        var created = false;
        var attached = false;
        try
        {
            await actorSessions
                .PrepareForTransferredActivationAsync(actorState, cancellationToken)
                .ConfigureAwait(false);
            preparedTransfer = true;
            var creation = await actorSessions
                .RelocateAndBindActorAsync(
                    targetAuthority.ActorId,
                    targetAuthority.StableType,
                    relocation,
                    ZLinkActorRelocationRegistry.ValidateIncomingPayload(
                        relocation,
                        targetAuthority.StableType,
                        relocation.PolicyKind == 2
                            ? ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType
                            : ZLinkRemoteActorJoinPackets.RecreateRelocationContentType,
                        participant.ApplicationState
                    ),
                    participant.ObjectGeneration,
                    effectiveTargetAuthorityOwnerGeneration,
                    ZLinkActorClaimMode.StagedRelocation,
                    publishActorRef: false,
                    cancellationToken
                )
                .ConfigureAwait(false);
            created = creation.Created;
            if (targetActivation is not null)
            {
                targetActivation.StageRelocatedPerActorMember(creation.Actor, actorState);
                attached = true;
            }
            actorState.StageRelocationSessionRoute(
                envelope.AggregateId.ToString("N"),
                ZLinkSessionRelocationWire.RestoreBinding(
                    participant,
                    targetAuthority.MeshName,
                    sourceFence.NodeGeneration,
                    sourceFence.OwnerLeaseGeneration
                ),
                remoteJoinRequest is not null
                    ? ZLinkRemoteActorJoinPackets.DecodeSessionRelocationContext(remoteJoinRequest)
                    : new ZLinkSessionRelocationContext(prepare.RelocationId, prepare.Coordinator)
            );
            if (remoteJoinRequest is not null)
                await runtime
                    .PrepareCanonicalRoutedActorJoinTargetAsync(
                        remoteJoinRecovery!.TargetSpotId,
                        actorState,
                        remoteJoinRequest,
                        current.Snapshot.Relocation?.Phase == Pb.RelocationPhase.Prepared,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            else
                actorState.Handoff.BeginCanonicalMaintenanceImport(
                    envelope.AggregateId.ToString("N"),
                    frames
                );
            (string SpotId, ulong ObjectGeneration)? previousMembership = null;
            if (remoteJoinRequest is not null)
            {
                if (
                    !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                        current.Snapshot.Payload.Span,
                        out var sourceMembership
                    )
                )
                    throw DataLost("Standalone Actor Join source membership is unavailable.");
                previousMembership = (
                    sourceMembership.CurrentSpotId,
                    sourceMembership.CurrentSpotGeneration
                );
            }
            var stage = new TargetStage(
                prepare,
                authenticatedSourceNodeRid,
                envelope,
                actorState,
                targetAuthority,
                frames,
                effectiveTargetAuthorityOwnerGeneration,
                previousMembership,
                targetActivation ?? actorState.Activation,
                remoteJoinRequest,
                remoteJoinRecovery,
                created,
                admission
            );
            stage.PreparedAuthority = await precommit
                .PrepareTargetAsync(
                    current.Snapshot,
                    envelope,
                    prepare,
                    cancellationToken,
                    runtime.ForceStopToken
                )
                .ConfigureAwait(false);
            setUnpublished(stage);
            if (actorState.NativeActorRef is { } nativeRef && created)
            {
                var pending = stage.OriginFor(
                    effectiveTargetAuthorityOwnerGeneration,
                    TimeSpan.Zero
                );
                node.Node.SetLocalActorAuthority(nativeRef, pending.CommittedOwner, pending);
            }
            if (!slot.TrySetStage(stage))
                throw new InvalidOperationException(
                    "Standalone Actor target stage owner changed under its attempt gate."
                );
            setUnpublished(null);
            claim?.Attach(
                stage.Terminal.Task,
                () =>
                    WatchUnverifiedTargetOnceAsync(key, authorityStore, runtime.ForceStopToken)
                        .AsTask(),
                () => ReferenceEquals(slot.Stage, stage) && !stage.AuthorityPublished
            );
            stage.BeginReadySubmission();
        }
        catch
        {
            try
            {
                if (remoteJoinRequest is not null && preparedTransfer)
                    await runtime
                        .AbortCanonicalRoutedActorJoinTargetAsync(
                            remoteJoinRecovery!.TargetSpotId,
                            actorState,
                            remoteJoinRequest,
                            created,
                            runtime.ForceStopToken
                        )
                        .ConfigureAwait(false);
                if (attached && actorState.Actor is { } attachedActor)
                    targetActivation!.AbortStagedRelocatedPerActorMember(attachedActor, actorState);
                if (remoteJoinRequest is null && created)
                    await actorSessions
                        .RollbackTransferredActorAsync(
                            targetAuthority.ActorId,
                            runtime.ForceStopToken
                        )
                        .ConfigureAwait(false);
            }
            finally
            {
                admission.Release();
            }
            throw;
        }
    }

    internal static ZLinkSpotActivation? ResolveTargetMembership(
        ZLinkSpotNodeRuntime node,
        ZLinkActorAuthorityPayload targetAuthority
    )
    {
        var owner = new ZLinkLocationOwnerToken(
            targetAuthority.OwnerId,
            targetAuthority.OwnerLeaseGeneration
        );
        if (targetAuthority.CurrentSpotKind == ZLinkSpotKind.Entry)
        {
            if (
                !StringComparer.Ordinal.Equals(targetAuthority.CurrentSpotId, node.EntrySpotId)
                || targetAuthority.CurrentSpotGeneration != targetAuthority.NodeGeneration
            )
                throw DataLost(
                    "Standalone Actor Entry Spot destination does not match "
                        + "the exact target node generation."
                );
            return null;
        }

        if (
            targetAuthority.CurrentSpotKind != ZLinkSpotKind.User
            || !node.Catalog.TryGetPerActorRelocationShell(
                targetAuthority.CurrentSpotId,
                targetAuthority.CurrentSpotGeneration,
                targetAuthority.NodeRid,
                targetAuthority.NodeGeneration,
                owner,
                out var activation
            )
        )
            throw DataLost(
                "Standalone Actor PerActor destination does not match an "
                    + "exact published target shell."
            );
        return activation;
    }

    private void MarkAuthorityPublished(TargetStage stage, ZLinkAuthoritySnapshot publication)
    {
        if (stage.AuthorityPublished)
            return;
        // The target commit ends the Restore (MeshNode §5.1).
        stage.Admission.Release();
        var actorRef =
            stage.ActorState.NativeActorRef
            ?? throw DataLost("Standalone Actor target native reference is unavailable.");
        var aggregateId = stage.Envelope.AggregateId.ToString("N");
        // The local authority admits new binds, so the binding that relocated is committed first.
        stage.ActorState.MarkRelocationSessionAuthorityCommitted(
            aggregateId,
            actorRef,
            publication.AuthorityOwnerGeneration,
            ZLinkMeshName.FromBoundary(
                stage.TargetAuthority.MeshName,
                nameof(stage.TargetAuthority.MeshName)
            ),
            stage.TargetAuthority.NodeGeneration,
            stage.TargetAuthority.OwnerLeaseGeneration
        );
        var followUntil =
            Stopwatch.GetElapsedTime(0) + registration.Locations.Options.MessageFollowDuration;
        runtime
            .GetSpotNodeRuntime(stage.TargetAuthority.MeshName, stage.TargetAuthority.NodeRid)
            .Node.SetLocalActorAuthority(
                actorRef,
                publication.AuthorityOwnerGeneration,
                stage.OriginFor(publication.AuthorityOwnerGeneration, followUntil)
            );
        if (!stage.ActorState.Handoff.IsAuthorityCommitted(aggregateId))
            stage.ActorState.Handoff.MarkAuthorityCommitted(
                aggregateId,
                stage.Participant.ObjectGeneration,
                actorRef.Generation
            );
        if (
            stage.RemoteJoinRequest is null
            && stage.TargetActivation is { } activation
            && stage.ActorState.Actor is { } actor
        )
            activation.PublishRelocatedPerActorMember(actor, stage.ActorState);
        stage.PublishAuthority(publication);
    }

    // Direct transfer carries its accepted journal on command 52. The target
    // publishes captured request results through the Relocation Store.
    private async ValueTask CompleteDirectRemoteJoinTargetWithLifecycleAsync(
        AttemptKey key,
        AttemptSlot slot,
        TargetStage stage,
        ZLinkRemoteActorJoinRequest request,
        ZLinkActorRelocationRecoveryRecord recovery,
        ZLinkAuthoritySnapshot committedAuthority,
        CancellationToken cancellationToken,
        Action dispatchOpened
    )
    {
        if (!runtime.IsOwnerAdmissionOpen)
            return;
        var lifecycleCompleted = true;
        await CompleteDirectRemoteJoinTargetAsync(
                key,
                slot,
                stage,
                request,
                recovery,
                committedAuthority,
                cancellationToken,
                dispatchOpened,
                async authority =>
                {
                    lifecycleCompleted = await runtime
                        .CompleteCanonicalRoutedActorJoinLifecycleAsync(
                            recovery.TargetSpotId,
                            stage.ActorState,
                            request,
                            recovery,
                            stage.PreviousMembership,
                            stage.TargetAuthorityOwnerGeneration,
                            cancellationToken,
                            authority,
                            ownsCompletion: true
                        )
                        .ConfigureAwait(false);
                    return lifecycleCompleted;
                }
            )
            .ConfigureAwait(false);
        if (!lifecycleCompleted)
            RemoveTargetStage(key, slot, stage);
    }

    private async ValueTask CompleteDirectRemoteJoinTargetAsync(
        AttemptKey key,
        AttemptSlot slot,
        TargetStage stage,
        ZLinkRemoteActorJoinRequest request,
        ZLinkActorRelocationRecoveryRecord recovery,
        ZLinkAuthoritySnapshot committedAuthority,
        CancellationToken cancellationToken,
        Action dispatchOpened,
        Func<ZLinkAuthoritySnapshot, ValueTask<bool>>? completeTargetLifecycle = null
    )
    {
        var owner = new ZLinkLocationOwnerToken(
            stage.TargetAuthority.OwnerId,
            checked((long)stage.TargetAuthority.OwnerLeaseGeneration)
        );
        var coordinator = runtime.CreateStandaloneActorProgressCoordinator(
            stage.TargetAuthority,
            stage.Prepare.TargetAttemptGeneration,
            stage.Envelope.AggregateId,
            owner
        );

        await runtime
            .CompleteDirectCanonicalRoutedActorJoinAsync(
                recovery.TargetSpotId,
                stage.ActorState,
                request,
                recovery,
                stage.TargetAuthority.MeshName,
                () =>
                    runtime.QueueCanonicalStandaloneActorFrames(
                        stage.ActorState,
                        stage.TargetAuthority,
                        stage.Envelope,
                        request.HandoffId,
                        committedAuthority,
                        stage.AcceptedFrames
                    ),
                AdvanceAndNormalizeAsync,
                cancellationToken,
                dispatchOpened,
                () => RemoveTargetStage(key, slot, stage),
                completeTargetLifecycle is null
                    ? null
                    : () => completeTargetLifecycle(committedAuthority),
                hasAcceptedRequests: stage.AcceptedFrames.Any(static frame =>
                    frame.RelocationReplyRouteId != 0
                ),
                targetOwner: owner,
                terminal: stage.Terminal
            )
            .ConfigureAwait(false);

        // Adopt ownership and invoke OnJoinedActor using the CAS-committed snapshot
        // with zero extra Store reads (#1359). Advance runtime phases and normalize
        // to steady afterwards according to spec §4.2 step 7.
        async ValueTask AdvanceAndNormalizeAsync(CancellationToken cleanupToken)
        {
            var observed = await coordinator
                .ReadOrNormalizedAsync(stage.Envelope, owner, cleanupToken)
                .ConfigureAwait(false);
            if (observed.Normalized is { } normalized)
            {
                if (
                    !IsExactSteadyTarget(
                        normalized,
                        stage.Participant.ObjectGeneration,
                        stage.TargetAuthorityOwnerGeneration,
                        stage.TargetAuthority
                    )
                )
                    throw DataLost("Standalone Actor target completion lost its authority.");
                return;
            }
            if (observed.Progress is not { } progress)
                return;
            if (progress.Canonical?.RuntimePhase == Pb.RelocationPhase.Committed)
            {
                var activating = await coordinator
                    .AdvanceCurrentPhaseAsync(
                        stage.Envelope,
                        Pb.RelocationPhase.Committed,
                        Pb.RelocationPhase.Activating,
                        owner,
                        cleanupToken
                    )
                    .ConfigureAwait(false);
                if (activating is null)
                    return;
                progress = activating;
            }
            if (progress.Canonical?.RuntimePhase == Pb.RelocationPhase.Activating)
            {
                var activated = await coordinator
                    .AdvanceCurrentPhaseAsync(
                        stage.Envelope,
                        Pb.RelocationPhase.Activating,
                        Pb.RelocationPhase.Activated,
                        owner,
                        cleanupToken
                    )
                    .ConfigureAwait(false);
                if (activated is null)
                    return;
            }
            await coordinator
                .NormalizeSteadyAsync(stage.Envelope, owner, cleanupToken)
                .ConfigureAwait(false);
        }
    }

    private async ValueTask ActivatePublishedTargetCoreAsync(
        TargetStage stage,
        CancellationToken cancellationToken
    )
    {
        if (!await IsCurrentTargetAttemptAsync(stage, cancellationToken).ConfigureAwait(false))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "A stale standalone Actor target attempt cannot activate.",
                retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
            );

        var targetOwner = new ZLinkLocationOwnerToken(
            stage.TargetAuthority.OwnerId,
            checked((long)stage.TargetAuthority.OwnerLeaseGeneration)
        );
        var progress = new ZLinkStandaloneActorRelocationProgressCoordinator(
            registration.Locations.ResolveStore()
                ?? throw new ZLinkConfigurationException("Location Store is not registered."),
            new ZLinkStandaloneActorRelocationTargetFence(
                stage.Envelope.AggregateId,
                stage.Prepare.TargetAttemptGeneration,
                stage.TargetAuthority.NodeRid,
                stage.TargetAuthority.NodeGeneration,
                targetOwner
            ),
            runtime.LocationLifecycle
        );
        var durable = await progress
            .ReadAsync(stage.Envelope, targetOwner, cancellationToken)
            .ConfigureAwait(false);
        if (durable.Canonical?.RuntimePhase == Pb.RelocationPhase.Committed)
            durable = await progress
                .AdvanceCanonicalPhaseAsync(
                    stage.Envelope,
                    Pb.RelocationPhase.Committed,
                    Pb.RelocationPhase.Activating,
                    targetOwner,
                    cancellationToken
                )
                .ConfigureAwait(false);
        if (durable.Canonical?.RuntimePhase == Pb.RelocationPhase.Activating)
        {
            await runtime
                .PrepareStandaloneActorRelocationTargetAsync(
                    stage.ActorState,
                    stage.Envelope.AggregateId.ToString("N")
                )
                .ConfigureAwait(false);
            _ = await progress
                .AdvanceCanonicalPhaseAsync(
                    stage.Envelope,
                    Pb.RelocationPhase.Activating,
                    Pb.RelocationPhase.Activated,
                    targetOwner,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        else if (durable.Canonical?.RuntimePhase != Pb.RelocationPhase.Activated)
        {
            throw DataLost("Standalone Actor target activation phase is not recoverable.");
        }
    }

    private async ValueTask FinishTargetStageAsync(
        AttemptKey key,
        AttemptSlot slot,
        TargetStage stage,
        CancellationToken cancellationToken,
        Action? dispatchOpened = null
    )
    {
        if (!stage.AuthorityPublished)
            throw DataLost("Standalone Actor target cannot open before its owner CAS.");
        if (!await IsCurrentTargetAttemptAsync(stage, cancellationToken).ConfigureAwait(false))
        {
            RemoveTargetStage(key, slot, stage);
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "A stale standalone Actor target attempt cannot publish completion.",
                retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
            );
        }

        var handoffId = stage.Envelope.AggregateId.ToString("N");
        await runtime
            .CompleteStandaloneActorRelocationTargetAsync(
                stage.ActorState,
                stage.TargetAuthority,
                stage.Prepare.TargetAttemptGeneration,
                stage.Envelope,
                handoffId,
                cancellationToken,
                finishTargetStage: () => RemoveTargetStage(key, slot, stage),
                acceptedFrames: stage.AcceptedFrames,
                dispatchOpened: dispatchOpened
            )
            .ConfigureAwait(false);
    }

    internal void SchedulePublishedTargetsReconciliation()
    {
        if (!runtime.IsOwnerAdmissionOpen || _targetAttempts.IsEmpty)
            return;
        runtime.TryRunDetached(
            "standalone-actor-reconcile-published",
            ReconcilePublishedTargetsAsync
        );
    }

    private async ValueTask ReconcilePublishedTargetsAsync(CancellationToken cancellationToken)
    {
        foreach (var pair in _targetAttempts.ToArray())
        {
            if (cancellationToken.IsCancellationRequested || !runtime.IsOwnerAdmissionOpen)
                return;
            if (TryAcquireTargetAttempt(pair.Key, pair.Value, out var lease))
            {
                using (lease)
                {
                    if (
                        !await ReconcilePublishedTargetSlotAsync(
                                pair.Key,
                                lease.Slot,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                    )
                        return;
                }
                continue;
            }
            if (
                pair.Value.Stage is { AuthorityPublished: true } published
                && published.RemoteJoinRequest is not null
                && published.RemoteJoinRecovery is not null
                && _targetAttempts.TryGetValue(pair.Key, out var currentSlot)
                && ReferenceEquals(currentSlot, pair.Value)
                && !await ReconcilePublishedTargetSlotAsync(pair.Key, pair.Value, cancellationToken)
                    .ConfigureAwait(false)
            )
                return;
        }
    }

    private async ValueTask<bool> ReconcilePublishedTargetSlotAsync(
        AttemptKey key,
        AttemptSlot slot,
        CancellationToken cancellationToken
    )
    {
        if (
            slot.Stage is not { AuthorityPublished: true } candidate
            || candidate.RemoteJoinRequest is null
            || candidate.RemoteJoinRecovery is null
        )
            return true;
        try
        {
            await slot.RunAsync(async () =>
                {
                    if (
                        slot.Stage is { AuthorityPublished: true } current
                        && current.RemoteJoinRequest is not null
                        && current.RemoteJoinRecovery is not null
                    )
                        await ReconcilePublishedTargetOnLaneAsync(
                                key,
                                slot,
                                current,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                })
                .ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure("standalone-actor-reconcile-published", exception);
            return true;
        }
        finally
        {
            CloseTargetAttemptIfEmpty(key, slot);
        }
    }

    internal async ValueTask ReconcilePublishedTargetAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        CancellationToken cancellationToken
    )
    {
        var key = new AttemptKey(
            prepare.RelocationId.High,
            prepare.RelocationId.Low,
            prepare.TargetAttemptGeneration
        );
        if (!TryAcquireTargetAttempt(key, out var lease))
            return;
        using var attemptLease = lease;
        try
        {
            await lease
                .Slot.RunAsync(async () =>
                {
                    if (lease.Slot.Stage is not { } stage || !stage.AuthorityPublished)
                        return;
                    await ReconcilePublishedTargetOnLaneAsync(
                            key,
                            lease.Slot,
                            stage,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                })
                .ConfigureAwait(false);
        }
        finally
        {
            CloseTargetAttemptIfEmpty(key, lease.Slot);
        }
    }

    private async ValueTask ReconcilePublishedTargetOnLaneAsync(
        AttemptKey key,
        AttemptSlot slot,
        TargetStage stage,
        CancellationToken cancellationToken
    )
    {
        var store =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var read = await store
            .ReadAuthorityAsync(stage.Participant.AuthorityKey, cancellationToken)
            .ConfigureAwait(false);
        if (read is not ZLinkAuthorityReadResult.Found found)
            throw DataLost("Standalone Actor target reconciliation lost its authority.");
        if (
            IsExactSteadyTarget(
                found.Snapshot,
                stage.Participant.ObjectGeneration,
                stage.TargetAuthorityOwnerGeneration,
                stage.TargetAuthority
            )
        )
        {
            if (
                stage.RemoteJoinRequest is { } steadyRequest
                && stage.RemoteJoinRecovery is { } steadyRecovery
                && !stage.ActorState.Handoff.IsTargetDispatchOpen(steadyRequest.HandoffId)
            )
            {
                await CompleteDirectRemoteJoinTargetWithLifecycleAsync(
                        key,
                        slot,
                        stage,
                        steadyRequest,
                        steadyRecovery,
                        stage.AuthorityPublication
                            ?? throw DataLost(
                                "Standalone Actor target reconciliation has no committed authority."
                            ),
                        cancellationToken,
                        static () => { }
                    )
                    .ConfigureAwait(false);
                return;
            }
            await FinishSteadyTargetAsync(key, slot, stage, found.Snapshot, cancellationToken)
                .ConfigureAwait(false);
            return;
        }
        if (!ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(found.Snapshot, out var canonical))
            throw DataLost("Standalone Actor target reconciliation lost its authority.");
        if (
            !ZLinkStandaloneActorRelocationTakeoverCoordinator.IsCurrentAttempt(
                found.Snapshot,
                stage.Envelope.AggregateId,
                stage.Prepare.TargetAttemptGeneration,
                stage.TargetAuthority
            )
        )
        {
            RemoveTargetStage(key, slot, stage);
            return;
        }
        if (
            canonical.RuntimePhase
            is not (
                Pb.RelocationPhase.Committed
                or Pb.RelocationPhase.Activating
                or Pb.RelocationPhase.Activated
                or Pb.RelocationPhase.Cleaning
                or Pb.RelocationPhase.Completed
            )
        )
            throw DataLost("Standalone Actor target reconciliation phase is invalid.");

        if (stage.RemoteJoinRequest is { } request && stage.RemoteJoinRecovery is { } recovery)
        {
            await CompleteDirectRemoteJoinTargetWithLifecycleAsync(
                    key,
                    slot,
                    stage,
                    request,
                    recovery,
                    found.Snapshot,
                    cancellationToken,
                    static () => { }
                )
                .ConfigureAwait(false);
            return;
        }
        if (
            canonical.RuntimePhase
            is (Pb.RelocationPhase.Committed or Pb.RelocationPhase.Activating)
        )
            await ActivatePublishedTargetCoreAsync(stage, cancellationToken).ConfigureAwait(false);
        await FinishTargetStageAsync(key, slot, stage, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask FinishSteadyTargetAsync(
        AttemptKey key,
        AttemptSlot slot,
        TargetStage stage,
        ZLinkAuthoritySnapshot steadyAuthority,
        CancellationToken cancellationToken
    )
    {
        //  Authority가 steady여도 bound session route는 아직 봉인돼 있을 수
        //  있다. 여기서 stage를 지우면 뒤늦게 도착하는 완료 명령은 stage를
        //  못 찾고 조용히 반환하므로, 그 seal을 풀 주체가 사라진다.
        await runtime
            .FinishRelocationTargetAsync(
                stage.ActorState,
                stage.TargetAuthority.MeshName,
                stage.Envelope.AggregateId.ToString("N"),
                steadyAuthority,
                cancellationToken
            )
            .ConfigureAwait(false);
        RemoveTargetStage(key, slot, stage);
    }

    internal static bool IsExactSteadyTarget(
        ZLinkAuthoritySnapshot snapshot,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        ZLinkActorAuthorityPayload targetAuthority
    )
    {
        if (
            snapshot.Relocation is not null
            || snapshot.ObjectGeneration != objectGeneration
            || snapshot.AuthorityOwnerGeneration != authorityOwnerGeneration
            || !StringComparer.Ordinal.Equals(snapshot.OwnerId, targetAuthority.OwnerId)
            || snapshot.OwnerLeaseGeneration != checked((long)targetAuthority.OwnerLeaseGeneration)
            || !ZLinkActorAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var steady)
        )
            return false;
        return steady == targetAuthority;
    }

    private async ValueTask DiscardSupersededTargetAsync(
        AttemptKey key,
        Action<TargetStage?> setUnpublished,
        CancellationToken cancellationToken
    )
    {
        if (!TryAcquireTargetAttempt(key, out var lease))
            return;
        using var attemptLease = lease;
        var terminal = await lease
            .Slot.RunAsync(() =>
            {
                if (lease.Slot.Abort is { } abort)
                    return abort.Terminal;
                if (lease.Slot.Stage is not { } stage)
                    return null;
                if (
                    stage.AuthorityPublished
                    || stage.TryBeginSettledCleanup(() => lease.Slot.TryRemoveStage(stage))
                        is not { } previousPhase
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.AlreadyExists,
                        "The previous Actor target attempt has already submitted cutover."
                    );
                var replacement = RegisterTargetAbortLocked(
                    key,
                    lease.Slot,
                    stage,
                    previousPhase,
                    replacing: true
                );
                setUnpublished(stage);
                return replacement.Terminal;
            })
            .ConfigureAwait(false);
        if (terminal is not null)
            await terminal.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal async ValueTask AbortTargetAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    )
    {
        var key = new AttemptKey(
            prepare.RelocationId.High,
            prepare.RelocationId.Low,
            prepare.TargetAttemptGeneration
        );
        if (!TryAcquireTargetAttempt(key, out var lease))
            return;
        using var attemptLease = lease;
        try
        {
            await lease
                .Slot.RunAsync(() =>
                {
                    if (lease.Slot.Abort is { } existingAbort)
                    {
                        existingAbort.Stage.ValidateRetry(prepare, authenticatedSourceNodeRid);
                        return ValueTask.CompletedTask;
                    }
                    if (lease.Slot.Stage is not { } stage || stage.AuthorityPublished)
                        return ValueTask.CompletedTask;
                    stage.ValidateRetry(prepare, authenticatedSourceNodeRid);
                    if (
                        stage.TryBeginExplicitAbort(() => lease.Slot.TryRemoveStage(stage)) is
                        { } previousPhase
                    )
                        _ = RegisterTargetAbortLocked(key, lease.Slot, stage, previousPhase);
                    return ValueTask.CompletedTask;
                })
                .ConfigureAwait(false);
        }
        finally
        {
            CloseTargetAttemptIfEmpty(key, lease.Slot);
        }
    }

    /// <summary>
    /// Spec 15 §4.2 newest-attempt-wins boundary for canonical Actor Join.
    /// A later admission has already displaced any pre-PREPARE temporary
    /// queue when it reaches here. If the displaced identity has since
    /// installed a target stage, reuse its normal target-abort path and wait
    /// for the cleanup to finish before the later admission can return
    /// Accepted. AuthorityPublished is the CAS boundary: from that point the
    /// winner is fixed and a later admission must not reopen target staging.
    /// </summary>
    internal async ValueTask AbortSupersededRoutedActorJoinPreparationAsync(
        string actorId,
        ulong actorGeneration,
        string newerHandoffId,
        CancellationToken cancellationToken
    )
    {
        foreach (var pair in _targetAttempts.ToArray())
        {
            // Spec 42: admission runs under the target Spot application turn.
            // Waiting for an unrelated relocation gate here can retain that
            // turn while the relocation owning the gate waits for another
            // Spot turn, forming a cross-Spot cycle. The routed-join identity
            // is published before target preparation takes its gate, so only
            // the exact Actor candidate needs the serialized recheck below.
            if (
                !pair.Value.MayOwnSupersededRoutedJoinPreparation(
                    actorId,
                    actorGeneration,
                    newerHandoffId
                )
            )
                continue;
            if (!TryAcquireTargetAttempt(pair.Key, pair.Value, out var lease))
                continue;

            Task? terminal = null;
            try
            {
                try
                {
                    terminal = await lease
                        .Slot.RunAsync(() =>
                        {
                            var stage = lease.Slot.Stage;
                            var request = stage?.RemoteJoinRequest;
                            if (
                                stage is null
                                || request is null
                                || stage.AuthorityPublished
                                || string.Equals(
                                    request.HandoffId,
                                    newerHandoffId,
                                    StringComparison.Ordinal
                                )
                                || !string.Equals(
                                    request.ActorId,
                                    actorId,
                                    StringComparison.Ordinal
                                )
                                || request.ActorGeneration != actorGeneration
                            )
                                return (Task?)null;

                            return
                                stage.TryBeginExplicitAbort(() => lease.Slot.TryRemoveStage(stage))
                                    is { } previousPhase
                                ? RegisterTargetAbortLocked(
                                    pair.Key,
                                    lease.Slot,
                                    stage,
                                    previousPhase
                                ).Terminal
                                : null;
                        })
                        .ConfigureAwait(false);
                }
                finally
                {
                    CloseTargetAttemptIfEmpty(pair.Key, lease.Slot);
                }
            }
            finally
            {
                lease.Dispose();
            }

            if (terminal is not null)
                await terminal.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private TargetAbort RegisterTargetAbortLocked(
        AttemptKey key,
        AttemptSlot slot,
        TargetStage stage,
        TargetReadySubmissionPhase previousPhase,
        bool replacing = false
    )
    {
        var abort = new TargetAbort(stage);
        if (!slot.TrySetAbort(abort))
            throw new InvalidOperationException(
                "Standalone Actor target abort barrier could not be registered."
            );
        if (
            TryRunTargetDiscard(stop => CompleteTargetAbortAsync(key, slot, abort, replacing, stop))
        )
            return abort;

        slot.TryRemoveAbort(abort);
        stage.RestoreAfterAbortSchedulingFailure(previousPhase);
        if (!slot.TrySetStage(stage))
            throw new InvalidOperationException(
                "Standalone Actor target abort scheduling rejection lost its prepared stage."
            );
        throw new InvalidOperationException(
            "Standalone Actor target abort could not enter the runtime task scope."
        );
    }

    // An attempt releases its participants at local rollback. The host still
    // owns the Store write until it settles or the stop deadline expires.
    private bool TryRunTargetDiscard(Func<CancellationToken, ValueTask> discard)
    {
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stop = runtime.ForceStopToken;
        _targetDiscards.TryAdd(done, 0);
        // A detached completion enters the attempt lane in its own turn.
        // Do not carry the submitting lane's AsyncLocal into the callback.
        if (
            ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
                runtime.TryRunDetached("standalone-actor-target-abort", RunAsync)
            )
        )
            return true;
        Finish();
        return false;

        async ValueTask RunAsync(CancellationToken _)
        {
            try
            {
                await discard(stop).ConfigureAwait(false);
            }
            finally
            {
                Finish();
            }
        }

        void Finish()
        {
            _targetDiscards.TryRemove(done, out _);
            done.TrySetResult();
        }
    }

    private async ValueTask<ZLinkAuthoritySnapshot?> SettleTargetAbortAsync(
        TargetStage stage,
        CancellationToken cancellationToken
    )
    {
        if (stage.PreparedAuthority is not { } prepared)
            return null;
        using var submission = CancellationTokenSource.CreateLinkedTokenSource(
            registration.Locations.ShutdownDeadline.Token,
            cancellationToken
        );
        var store =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        return await new ZLinkStandaloneActorRelocationPrecommitCoordinator(store)
            .AbortTargetAsync(
                prepared,
                stage.Envelope,
                stage.Prepare,
                () => IsTargetOwnerLeaseValid(stage.TargetAuthority),
                registration.Locations.Options.PollingInterval,
                submission.Token
            )
            .ConfigureAwait(false);
    }

    private async ValueTask CompleteTargetAbortAsync(
        AttemptKey key,
        AttemptSlot slot,
        TargetAbort abort,
        bool replacing,
        CancellationToken cancellationToken
    )
    {
        var stage = abort.Stage;
        var settleBeforeRollback = !replacing && stage.CutoverVerified;
        Exception? failure = null;
        try
        {
            ZLinkAuthoritySnapshot? committed = null;
            if (settleBeforeRollback)
            {
                try
                {
                    committed = await SettleTargetAbortAsync(stage, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                    when (cancellationToken.IsCancellationRequested
                        || registration.Locations.ShutdownDeadline.IsCancellationRequested
                    )
                {
                    // The deadline ends Store work. Local rollback still owns the admission.
                }
                catch (Exception error)
                {
                    failure = error;
                }
            }
            if (committed is not null)
            {
                // The abort owns this slot through its terminal, including during drain.
                await slot.RunAsync(async () =>
                    {
                        if (!slot.TryRemoveAbort(abort) || !slot.TrySetStage(stage))
                            throw DataLost("Committed Actor target lost its stage.");
                        MarkAuthorityPublished(stage, committed);
                        await ReconcilePublishedTargetOnLaneAsync(
                                key,
                                slot,
                                stage,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    })
                    .ConfigureAwait(false);
                return;
            }
            try
            {
                if (
                    stage.RemoteJoinRequest is { } remoteJoinRequest
                    && stage.RemoteJoinRecovery is { } remoteJoinRecovery
                )
                {
                    await runtime
                        .RollbackCanonicalRoutedActorJoinPreparationAsync(
                            remoteJoinRecovery.TargetSpotId,
                            stage.ActorState,
                            remoteJoinRequest,
                            stage.CreatedTransferredActor,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }
                else
                {
                    DetachTargetMembership(stage);
                    stage.ActorState.AbortRelocationSessionRoute(
                        stage.Envelope.AggregateId.ToString("N")
                    );
                    await actorSessions
                        .RollbackTransferredActorAsync(stage.ActorState.ActorId, cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            finally
            {
                stage.Admission.Release();
            }
            if (failure is null)
            {
                abort.Complete();
                stage.Terminal.TrySetResult();
            }
        }
        catch (Exception error)
        {
            failure = failure is null ? error : new AggregateException(failure, error);
        }
        if (failure is not null)
        {
            await slot.RunAsync(() => slot.TryRemoveAbort(abort)).ConfigureAwait(false);
            CloseTargetAttemptIfEmpty(key, slot);
            stage.Terminal.TrySetException(failure);
        }
        // The attempt lane excluded NewOwner. Retire the fixed version even
        // when participant rollback failed, after reporting its local terminal.
        if (!replacing && !settleBeforeRollback)
        {
            try
            {
                await SettleTargetAbortAsync(stage, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception error) when (failure is not null)
            {
                throw new AggregateException(failure, error);
            }
        }
        if (failure is not null)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
    }

    private static void DetachTargetMembership(TargetStage stage)
    {
        if (stage.TargetActivation is not { } activation || stage.ActorState.Actor is not { } actor)
            return;
        activation.AbortStagedRelocatedPerActorMember(actor, stage.ActorState);
    }

    private void RemoveTargetStage(AttemptKey key, AttemptSlot slot, TargetStage stage)
    {
        if (!slot.TryRemoveStage(stage))
            return;
        stage.Terminal.TrySetResult();
        stage.Admission.Release();
        CloseTargetAttemptIfEmpty(key, slot);
    }

    internal async ValueTask<bool> HasFinishingActorTargetAsync(CancellationToken cancellationToken)
    {
        if (registration.Locations.ResolveStore() is not { } store)
            return false;

        // Actor Join and standalone relocation both hold a target stage from
        // commit to publication release. The Store can settle first.
        HashSet<ZLinkAuthorityKey>? checkedKeys = null;
        foreach (var (_, slot) in _targetAttempts)
        {
            if (
                slot.Stage is not { } stage
                || stage.ActorState is not { Actor: not null, NativeActorRef: { } actor }
            )
                continue;
            var key = stage.Participant.AuthorityKey;
            if (!(checkedKeys ??= []).Add(key))
                continue;

            var read = await store.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
            if (
                read is ZLinkAuthorityReadResult.Found found
                && found.Snapshot.ObjectGeneration == actor.Generation
                && found.Snapshot.Allocation.Descriptor.Rid == actor.NodeRid
                && ZLinkAuthorityRelocation.FinishingTarget(found.Snapshot) is not null
            )
                return true;
        }
        return false;
    }

    internal Task? FindTargetTerminal(
        ZLinkCanonicalRelocationAuthorityState previous,
        ZLinkAuthorityKey key
    )
    {
        if (
            !_targetAttempts.TryGetValue(
                new AttemptKey(
                    previous.RelocationHigh,
                    previous.RelocationLow,
                    previous.TargetAttemptGeneration
                ),
                out var slot
            )
            || slot.Stage is not { } stage
            || stage.Participant.AuthorityKey != key
        )
            return null;
        return stage.Terminal.Task;
    }

    // Called only on the attempt lane, before cutover verification. The lane
    // keeps a verified attempt through its whole CAS settlement and activation.
    private bool EndUnverifiedTarget(AttemptKey key, AttemptSlot slot, bool fenceSettled)
    {
        if (slot.Stage is not { } stage)
            return true;
        if (stage.AuthorityPublished)
            return false;
        if (
            !fenceSettled
            && stage.TargetActivation is not { IsDisposed: true }
            && Volatile.Read(ref _targetAttemptAdmissionSealed) == 0
            && !runtime.DrainAdmission.IsTerminallySealed
        )
            return false;
        if (stage.TryBeginSettledCleanup(() => slot.TryRemoveStage(stage)) is { } previousPhase)
            _ = RegisterTargetAbortLocked(key, slot, stage, previousPhase);
        return true;
    }

    internal async ValueTask DiscardLocationSpotAsync(ZLinkSpotActivation spot)
    {
        foreach (var pair in _targetAttempts.ToArray())
        {
            if (!TryAcquireTargetAttempt(pair.Key, pair.Value, out var lease))
                continue;
            Task? terminal;
            using (lease)
            {
                terminal = await lease
                    .Slot.RunAsync(() =>
                    {
                        if (
                            lease.Slot.Stage is { } stage
                            && ReferenceEquals(stage.TargetActivation, spot)
                        )
                            EndUnverifiedTarget(pair.Key, lease.Slot, fenceSettled: false);
                        return
                            lease.Slot.Abort is { } abort
                            && ReferenceEquals(abort.Stage.TargetActivation, spot)
                            ? abort.Terminal
                            : null;
                    })
                    .ConfigureAwait(false);
                CloseTargetAttemptIfEmpty(pair.Key, lease.Slot);
            }
            if (terminal is not null)
                await terminal.ConfigureAwait(false);
        }
    }

    internal async ValueTask SealAndDrainTargetAttemptsAsync(CancellationToken cancellationToken)
    {
        Interlocked.Exchange(ref _targetAttemptAdmissionSealed, 1);
        var attempts = _targetAttempts.ToArray();
        foreach (var pair in attempts)
            pair.Value.MarkClosing();
        // Accepted prepares must finish installing their stage before the
        // owner settles the seal. Closing blocks new leases, not existing users.
        await Task.WhenAll(attempts.Select(static pair => pair.Value.Quiesced))
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);
        var drainExecution = ZLinkRuntimeTaskRunner.CurrentExecution;
        var terminals = await Task.WhenAll(
                attempts.Select(pair =>
                    pair.Value.RunAsync(() =>
                        {
                            // A queued turn runs in the lane drainer's context.
                            using var scope = ZLinkRuntimeTaskRunner.EnterExecution(drainExecution);
                            EndUnverifiedTarget(pair.Key, pair.Value, fenceSettled: false);
                            // A failed rollback can remove its barrier on the next turn.
                            return pair.Value.Abort?.Terminal;
                        })
                        .AsTask()
                )
            )
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);
        try
        {
            await DrainAsync().ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // A terminal can already be faulted while WhenAll still has a queued
            // continuation. Preserve that rollback failure across either deadline wait.
            foreach (var terminal in terminals)
                if (terminal is { IsFaulted: true })
                    await terminal.ConfigureAwait(false);
            throw;
        }

        async Task DrainAsync()
        {
            try
            {
                await Task.WhenAll(terminals.OfType<Task>())
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                // Once leases have returned, the drain owns any failed abort left in a slot.
                foreach (var (key, slot) in attempts)
                    if (
                        slot.Abort is { Terminal.IsFaulted: true } failed
                        && slot.TryRemoveAbort(failed)
                    )
                        TryRemoveClosedTargetAttempt(key, slot);

                await Task.WhenAll(_targetDiscards.Keys.Select(static done => done.Task))
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        SchedulePublishedTargetsReconciliation();
    }

    internal void CompleteTargetGenerationReset()
    {
        foreach (var pair in _targetAttempts)
        {
            pair.Value.Reset();
            pair.Value.MarkClosing();
            TryRemoveClosedTargetAttempt(pair.Key, pair.Value);
        }
        Volatile.Write(ref _targetAttemptAdmissionSealed, 0);
    }

    internal AttemptSlotLease AcquireTargetAttempt(AttemptKey key)
    {
        while (true)
        {
            if (Volatile.Read(ref _targetAttemptAdmissionSealed) != 0)
                throw TargetAttemptAdmissionSealed();
            var slot = _targetAttempts.GetOrAdd(key, static _ => new AttemptSlot());
            if (Volatile.Read(ref _targetAttemptAdmissionSealed) != 0)
            {
                slot.MarkClosing();
                TryRemoveClosedTargetAttempt(key, slot);
                throw TargetAttemptAdmissionSealed();
            }
            if (slot.TryAcquire())
                return new AttemptSlotLease(this, key, slot);
            if (
                slot.IsEmpty
                && slot.CanRemove
                && _targetAttempts.TryRemove(new KeyValuePair<AttemptKey, AttemptSlot>(key, slot))
            )
                continue;
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Standalone Actor target attempt is closing.",
                retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
            );
        }
    }

    private static ZLinkFrameworkException TargetAttemptAdmissionSealed() =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            "Standalone Actor target attempt admission is sealed.",
            retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
        );

    private bool TryAcquireTargetAttempt(AttemptKey key, out AttemptSlotLease lease)
    {
        if (_targetAttempts.TryGetValue(key, out var slot) && slot.TryAcquire())
        {
            lease = new AttemptSlotLease(this, key, slot);
            return true;
        }
        if (slot is not null)
            TryRemoveClosedTargetAttempt(key, slot);
        lease = default;
        return false;
    }

    private bool TryAcquireTargetAttempt(
        AttemptKey key,
        AttemptSlot slot,
        out AttemptSlotLease lease
    )
    {
        if (
            _targetAttempts.TryGetValue(key, out var current)
            && ReferenceEquals(current, slot)
            && slot.TryAcquire()
        )
        {
            lease = new AttemptSlotLease(this, key, slot);
            return true;
        }
        TryRemoveClosedTargetAttempt(key, slot);
        lease = default;
        return false;
    }

    private void CloseTargetAttemptIfEmpty(AttemptKey key, AttemptSlot slot)
    {
        if (!slot.IsEmpty)
            return;
        slot.MarkClosing();
        TryRemoveClosedTargetAttempt(key, slot);
    }

    private void ReleaseTargetAttempt(AttemptKey key, AttemptSlot slot)
    {
        if (slot.Release())
            TryRemoveClosedTargetAttempt(key, slot);
    }

    private void TryRemoveClosedTargetAttempt(AttemptKey key, AttemptSlot slot)
    {
        if (slot.IsEmpty && slot.CanRemove)
            _targetAttempts.TryRemove(new KeyValuePair<AttemptKey, AttemptSlot>(key, slot));
    }

    private async ValueTask<bool> IsCurrentTargetAttemptAsync(
        TargetStage stage,
        CancellationToken cancellationToken
    )
    {
        var store =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var read = await store
            .ReadAuthorityAsync(stage.Participant.AuthorityKey, cancellationToken)
            .ConfigureAwait(false);
        return read is ZLinkAuthorityReadResult.Found found
            && ZLinkStandaloneActorRelocationTakeoverCoordinator.IsCurrentAttempt(
                found.Snapshot,
                stage.Envelope.AggregateId,
                stage.Prepare.TargetAttemptGeneration,
                stage.TargetAuthority
            );
    }

    internal static ZLinkActorAcceptedRecord[] DecodeAcceptedRecords(
        IReadOnlyList<ZLinkRelocationQueuedJob> jobs
    )
    {
        try
        {
            return jobs.OrderBy(static job => job.AcceptedSequence)
                .Where(static job => !job.IsJoinRecovery)
                .Select(job =>
                    ZLinkCanonicalActorAcceptedJournal
                        .Decode(job.RequireFrozenRecord(), checked((long)job.AcceptedSequence))
                        .Accepted
                )
                .ToArray();
        }
        catch (Exception exception) when (exception is InvalidDataException or OverflowException)
        {
            throw DataLost("Standalone Actor accepted queue is malformed.", exception);
        }
    }

    internal static IReadOnlyList<ZLinkActorAcceptedRecord> CreateAcceptedRecords(
        IReadOnlyList<ZLinkActorHandoffFrame> frames
    )
    {
        ArgumentNullException.ThrowIfNull(frames);
        if (frames.Count == 0)
            return [];
        var accepted = new ZLinkActorAcceptedRecord[frames.Count];
        for (var index = 0; index < frames.Count; index++)
        {
            var frame = frames[index];
            if (
                frame.RequestSource is not { } requestSource
                || requestSource.NodeRid.IsEmpty
                || requestSource.NodeGeneration == 0
                || requestSource.LeaseGeneration == 0
                || string.IsNullOrWhiteSpace(requestSource.OwnerId)
                || frame.SourceNodeGeneration != requestSource.NodeGeneration
                || !frame.SourceNodeRid.AsSpan().SequenceEqual(requestSource.NodeRid.ToBytes())
            )
                throw DataLost("Standalone Actor accepted request lost its ingress source fence.");
            accepted[index] = new ZLinkActorAcceptedRecord(frame, requestSource);
        }
        return accepted;
    }

    private static void ValidatePrepare(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    )
    {
        if (
            prepare.Object.Kind != 1
            || prepare.InitiatorRole != ZLinkRelocationRole.Source
            || prepare.TargetAttemptGeneration == 0
            || prepare.SourceNodeRid != authenticatedSourceNodeRid
            || prepare.Coordinator.NodeRid != authenticatedSourceNodeRid
            || prepare.Coordinator.NodeGeneration != prepare.SourceNodeGeneration
        )
            throw DataLost("Standalone Actor command 40 fence is invalid.");
    }

    private static ZLinkFrameworkException DataLost(string message, Exception? inner = null) =>
        new(
            ZLinkFrameworkErrorKind.DataLost,
            message,
            retryAdvice: ZLinkRetryAdvice.DoNotRetry,
            inner
        );

    internal readonly record struct AttemptKey(
        ulong RelocationHigh,
        ulong RelocationLow,
        ulong AttemptGeneration
    );

    internal readonly struct AttemptSlotLease : IDisposable
    {
        private readonly ZLinkStandaloneActorRelocationRuntime _owner;
        private readonly AttemptKey _key;
        internal AttemptSlot Slot { get; }

        internal AttemptSlotLease(
            ZLinkStandaloneActorRelocationRuntime owner,
            AttemptKey key,
            AttemptSlot slot
        )
        {
            _owner = owner;
            _key = key;
            Slot = slot;
        }

        public void Dispose() => _owner.ReleaseTargetAttempt(_key, Slot);
    }

    internal sealed class AttemptSlot
    {
        internal readonly ZLinkStateLane _lane = new();
        internal readonly ZLinkRelocationAttemptLeaseState _leases = new();
        private RoutedJoinPreparationIdentity? _routedJoinPreparation;
        private TargetStage? _stage;
        private TargetAbort? _abort;

        internal TargetStage? Stage => Volatile.Read(ref _stage);
        internal TargetAbort? Abort => Volatile.Read(ref _abort);
        internal bool IsEmpty => Stage is null && Abort is null;
        internal Task Quiesced => _leases.Quiesced;

        internal bool TryAcquire() => _leases.TryAcquire();

        internal bool Release() => _leases.Release();

        internal void MarkClosing() => _leases.MarkClosing();

        internal bool CanRemove => _leases.CanRemove;

        internal void ObserveRoutedJoinPreparation(ZLinkRemoteActorJoinRequest request) =>
            Interlocked.CompareExchange(
                ref _routedJoinPreparation,
                new RoutedJoinPreparationIdentity(
                    request.ActorId,
                    request.ActorGeneration,
                    request.HandoffId
                ),
                null
            );

        internal bool MayOwnSupersededRoutedJoinPreparation(
            string actorId,
            ulong actorGeneration,
            string newerHandoffId
        )
        {
            var preparation = Volatile.Read(ref _routedJoinPreparation);
            return preparation is not null
                && preparation.ActorGeneration == actorGeneration
                && string.Equals(preparation.ActorId, actorId, StringComparison.Ordinal)
                && !string.Equals(preparation.HandoffId, newerHandoffId, StringComparison.Ordinal);
        }

        internal bool TrySetStage(TargetStage stage) =>
            Interlocked.CompareExchange(ref _stage, stage, null) is null;

        internal bool TryRemoveStage(TargetStage stage) =>
            ReferenceEquals(Interlocked.CompareExchange(ref _stage, null, stage), stage);

        internal bool TrySetAbort(TargetAbort abort) =>
            Interlocked.CompareExchange(ref _abort, abort, null) is null;

        internal bool TryRemoveAbort(TargetAbort abort) =>
            ReferenceEquals(Interlocked.CompareExchange(ref _abort, null, abort), abort);

        internal void Reset()
        {
            Volatile.Write(ref _routedJoinPreparation, null);
            Volatile.Write(ref _stage, null);
            Volatile.Write(ref _abort, null);
        }

        internal ValueTask RunAsync(Func<ValueTask> work) => _lane.RunAsync(work);

        internal async ValueTask<T> RunAsync<T>(Func<T> work) =>
            await _lane.RunAsync(work).ConfigureAwait(false);
    }

    private sealed record RoutedJoinPreparationIdentity(
        string ActorId,
        ulong ActorGeneration,
        string HandoffId
    );

    internal sealed class TargetAbort(TargetStage stage)
    {
        private int _completed;
        internal TargetStage Stage { get; } = stage;
        internal TimeSpan CreatedAt { get; } = Stopwatch.GetElapsedTime(0);
        internal bool IsCompleted => Volatile.Read(ref _completed) != 0;
        internal Task Terminal => Stage.Terminal.Task;

        internal void Complete() => Volatile.Write(ref _completed, 1);
    }

    internal sealed class TargetStage(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId sourceNodeRid,
        ZLinkRelocationEnvelope envelope,
        ZLinkActorRuntimeState actorState,
        ZLinkActorAuthorityPayload targetAuthority,
        IReadOnlyList<ZLinkActorHandoffFrame> acceptedFrames,
        ulong targetAuthorityOwnerGeneration,
        (string SpotId, ulong ObjectGeneration)? previousMembership,
        ZLinkSpotActivation? targetActivation,
        ZLinkRemoteActorJoinRequest? remoteJoinRequest,
        ZLinkActorRelocationRecoveryRecord? remoteJoinRecovery,
        bool createdTransferredActor,
        ZLinkActivationConcurrencyAdmission.Lease admission
    )
    {
        private readonly ZLinkStateLane _lane = new();
        internal TaskCompletionSource Terminal { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal ZLinkActivationConcurrencyAdmission.Lease Admission { get; } = admission;
        private readonly List<ZLinkActorHandoffFrame> _acceptedFrames = [.. acceptedFrames];
        private TargetReadySubmissionPhase _readySubmissionPhase;
        private bool _watchingCutover;
        internal ZLinkAuthoritySnapshot? PreparedAuthority { get; set; }
        internal bool CutoverVerified { get; private set; }
        internal ZLinkServiceWireCodec.RelocationPrepareRecord Prepare { get; } = prepare;
        internal RoutingId SourceNodeRid { get; } = sourceNodeRid;
        internal ZLinkRelocationEnvelope Envelope { get; } = envelope;
        internal ZLinkRelocationParticipantEnvelope Participant => Envelope.Participants[0];

        internal ZLinkRelocationOrigin OriginFor(ulong owner, TimeSpan until) =>
            new(
                SourceNodeRid,
                Prepare.SourceNodeGeneration,
                Participant.AuthorityOwnerGeneration,
                owner,
                until
            );

        internal ZLinkActorRuntimeState ActorState { get; } = actorState;
        internal (string SpotId, ulong ObjectGeneration)? PreviousMembership { get; } =
            previousMembership;
        internal ZLinkSpotActivation? TargetActivation { get; } = targetActivation;
        internal ZLinkRemoteActorJoinRequest? RemoteJoinRequest { get; } = remoteJoinRequest;
        internal ZLinkActorRelocationRecoveryRecord? RemoteJoinRecovery { get; } =
            remoteJoinRecovery;
        internal bool CreatedTransferredActor { get; } = createdTransferredActor;
        internal ZLinkActorAuthorityPayload TargetAuthority { get; } = targetAuthority;
        private ZLinkAuthoritySnapshot? _authorityPublication;
        internal ZLinkAuthoritySnapshot? AuthorityPublication => _authorityPublication;
        internal ulong TargetAuthorityOwnerGeneration =>
            _authorityPublication?.AuthorityOwnerGeneration ?? targetAuthorityOwnerGeneration;

        internal void PublishAuthority(ZLinkAuthoritySnapshot publication) =>
            _authorityPublication = publication;

        internal IReadOnlyList<ZLinkActorHandoffFrame> AcceptedFrames => _acceptedFrames;
        internal long NextArrivalIndex =>
            _acceptedFrames.Count == 0 ? 1 : checked(_acceptedFrames[^1].ArrivalIndex + 1);
        internal bool AuthorityPublished => _authorityPublication is not null;

        private readonly List<ZLinkServiceWireCodec.FrozenRecord> _relayRecords = [];

        internal void Append(ZLinkActorHandoffFrame frame) => _acceptedFrames.Add(frame);

        internal void ReceiveRelayRecord(ZLinkServiceWireCodec.FrozenRecord record) =>
            _relayRecords.Add(record);

        /// <summary>
        /// Relocation flow §4.4: the boundary batch is the last
        /// <c>count</c> records received on the ordered connection before
        /// this cutover — the batch the source sent immediately before it, so
        /// a retransmitted whole batch replaces an earlier partial copy. Its
        /// count and CRC-32C must match the cutover; the verified records are
        /// handed out once.
        /// </summary>
        internal IReadOnlyList<ZLinkServiceWireCodec.FrozenRecord> TakeVerifiedBoundary(
            ZLinkServiceWireCodec.RelocationCutoverRecord cutover
        )
        {
            if (cutover.BoundaryRecordCount > (ulong)_relayRecords.Count)
                throw DataLost("Command 34 boundary count exceeds the received relay records.");
            var batch = _relayRecords
                .Skip(_relayRecords.Count - (int)cutover.BoundaryRecordCount)
                .ToArray();
            if (
                cutover.BoundaryChecksumCrc32c
                != ZLinkRelocationBoundaryBatch.ComputeChecksum(
                    batch.Select(static record =>
                        record.ReceivedBytes
                        ?? throw DataLost("The boundary record bytes are missing.")
                    )
                )
            )
                throw DataLost("Command 34 boundary values do not match the received relay batch.");
            CutoverVerified = true;
            _relayRecords.Clear();
            return batch;
        }

        internal void BeginReadySubmission()
        {
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    switch (_readySubmissionPhase)
                    {
                        case TargetReadySubmissionPhase.None:
                            _readySubmissionPhase = TargetReadySubmissionPhase.Pending;
                            return;
                        //  An identical-retry Prepare that arrives while a READY
                        //  submission is already in flight (or has landed)
                        //  attaches to that submission instead of failing: READY
                        //  is a one-way submission with no completion reply
                        //  (spec 52 §4.1), duplicate READY records are idempotent
                        //  at the source, and NACKing here would fault the shared
                        //  pending-prepare waiter the original caller still owns.
                        case TargetReadySubmissionPhase.Pending:
                        case TargetReadySubmissionPhase.Submitted:
                            return;
                        default:
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.Unavailable,
                                "Standalone Actor target cleanup is still in progress.",
                                retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
                            );
                    }
                })
            );
        }

        private bool ClaimCutoverWatch()
        {
            if (_watchingCutover)
                return false;
            _watchingCutover = true;
            return true;
        }

        internal bool TryMarkReadySubmitted(Func<bool> isCurrent)
        {
            var claimed = AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (_readySubmissionPhase == TargetReadySubmissionPhase.Aborting)
                        return false;
                    if (_readySubmissionPhase == TargetReadySubmissionPhase.Submitted)
                        return false;
                    _readySubmissionPhase = TargetReadySubmissionPhase.Submitted;
                    return ClaimCutoverWatch();
                })
            );
            // The state transition is claimed in the lane before this
            // caller-owned check. It may re-enter the relocation owner.
            return claimed && isCurrent();
        }

        internal bool TryMarkReadySubmissionFailed(Func<bool> isCurrent)
        {
            var claimed = AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (_readySubmissionPhase != TargetReadySubmissionPhase.Pending)
                        return false;
                    _readySubmissionPhase = TargetReadySubmissionPhase.None;
                    return ClaimCutoverWatch();
                })
            );
            return claimed && isCurrent();
        }

        internal TargetReadySubmissionPhase? TryBeginExplicitAbort(Func<bool> remove)
        {
            var previousPhase = AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (
                        _readySubmissionPhase
                        is TargetReadySubmissionPhase.Submitted
                            or TargetReadySubmissionPhase.Aborting
                    )
                        return (TargetReadySubmissionPhase?)null;
                    var previous = _readySubmissionPhase;
                    _readySubmissionPhase = TargetReadySubmissionPhase.Aborting;
                    return previous;
                })
            );
            return previousPhase is { } previous ? RemoveForAbort(previous, remove) : null;
        }

        internal TargetReadySubmissionPhase? TryBeginSettledCleanup(Func<bool> remove)
        {
            var previousPhase = AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    var previous = _readySubmissionPhase;
                    _readySubmissionPhase = TargetReadySubmissionPhase.Aborting;
                    return previous;
                })
            );
            return RemoveForAbort(previousPhase, remove);
        }

        private TargetReadySubmissionPhase? RemoveForAbort(
            TargetReadySubmissionPhase previousPhase,
            Func<bool> remove
        )
        {
            // Removal is caller-owned and can re-enter the attempt owner, so
            // it deliberately runs outside the TargetStage state lane.
            if (remove())
                return previousPhase;
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (_readySubmissionPhase == TargetReadySubmissionPhase.Aborting)
                        _readySubmissionPhase = previousPhase;
                })
            );
            return null;
        }

        internal void RestoreAfterAbortSchedulingFailure(TargetReadySubmissionPhase previousPhase)
        {
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (_readySubmissionPhase != TargetReadySubmissionPhase.Aborting)
                        throw DataLost(
                            "Standalone Actor abort scheduling rejection lost its READY owner."
                        );
                    _readySubmissionPhase = previousPhase;
                })
            );
        }

        internal void ValidateRetry(
            ZLinkServiceWireCodec.RelocationPrepareRecord retry,
            RoutingId authenticatedSourceNodeRid
        )
        {
            if (
                SourceNodeRid != authenticatedSourceNodeRid
                || !ZLinkServiceWireCodec
                    .EncodeRelocationPrepare(Prepare)
                    .AsSpan()
                    .SequenceEqual(ZLinkServiceWireCodec.EncodeRelocationPrepare(retry))
            )
                throw DataLost("Standalone Actor relocation retry changed its exact attempt.");
        }

        internal void ValidateData(
            ZLinkServiceWireCodec.RelocationDataRecord data,
            RoutingId authenticatedSourceNodeRid
        )
        {
            if (AuthorityPublished)
                throw DataLost("Standalone Actor command 31 changed its prepared attempt.");
            ValidateExactAttemptFence(
                authenticatedSourceNodeRid,
                data.SenderRole,
                data.RelocationId,
                data.TargetAttemptGeneration,
                data.Coordinator,
                data.Object,
                "Standalone Actor command 31 changed its prepared attempt."
            );
        }

        internal void ValidateCutover(
            ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
            RoutingId authenticatedSourceNodeRid
        ) =>
            ValidateExactAttemptFence(
                authenticatedSourceNodeRid,
                cutover.SenderRole,
                cutover.RelocationId,
                cutover.TargetAttemptGeneration,
                cutover.Coordinator,
                cutover.Object,
                "Standalone Actor command 34 changed its prepared attempt."
            );

        //  Both command 31 (Data) and command 34 (Cutover) must still carry
        //  the exact identity this target attempt was Prepared with — same
        //  sender, same relocation/attempt/coordinator fence, same object.
        //  Owning the comparison here keeps the two commands from drifting
        //  when the fence grows a field.
        private void ValidateExactAttemptFence(
            RoutingId authenticatedSourceNodeRid,
            ZLinkRelocationRole senderRole,
            ZLinkServiceWireCodec.RelocationWireId relocationId,
            ulong targetAttemptGeneration,
            ZLinkServiceWireCodec.RelocationCoordinatorFence coordinator,
            ZLinkServiceWireCodec.RelocationObjectRecord relocationObject,
            string errorMessage
        )
        {
            if (
                SourceNodeRid != authenticatedSourceNodeRid
                || senderRole != ZLinkRelocationRole.Source
                || relocationId != Prepare.RelocationId
                || targetAttemptGeneration != Prepare.TargetAttemptGeneration
                || coordinator != Prepare.Coordinator
                || relocationObject != Prepare.Object
            )
                throw DataLost(errorMessage);
        }
    }

    internal enum TargetReadySubmissionPhase
    {
        None = 0,
        Pending = 1,
        Submitted = 2,
        Aborting = 3,
    }
}

internal sealed class ZLinkRelocationAttemptLeaseState
{
    private readonly ZLinkStateLane _lane = new();
    private readonly TaskCompletionSource _quiesced = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private int _users;
    internal bool _closing;

    internal Task Quiesced => _quiesced.Task;

    internal bool TryAcquire()
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_closing)
                    return false;
                _users++;
                return true;
            })
        );
    }

    internal bool Release()
    {
        var quiesced = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_users == 0)
                    throw new InvalidOperationException(
                        "Relocation attempt lease was released without an owner."
                    );
                _users--;
                return _closing && _users == 0;
            })
        );
        if (quiesced)
            _quiesced.TrySetResult();
        return quiesced;
    }

    internal void MarkClosing()
    {
        var quiesced = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                _closing = true;
                return _users == 0;
            })
        );
        if (quiesced)
            _quiesced.TrySetResult();
    }

    internal bool CanRemove
    {
        get => AwaitStateLane(_lane.RunAsync(() => _closing && _users == 0));
    }
}

internal sealed partial class ZLinkFrameworkRuntime
{
    private const string DurableActorReplyContentType =
        "application/x-zlink-actor-relocation-reply-v1";
    private const int DurableActorReplyRouteSize = sizeof(ulong);

    internal IReadOnlyList<Task<bool>> RelayStandaloneActorRelocationTrailing(
        ZLinkActorRuntimeState actorState,
        ZLinkBackendActorRef sourceActorRef,
        IReadOnlyList<ZLinkActorHandoffFrame> frames
    )
    {
        if (frames.Count == 0)
            return [];
        var resolution = actorState.Handoff.RouteFrame(sourceActorRef, sourceActorRef);
        if (
            resolution.Route != ZLinkActorFrameRoute.MessageFollow
            || resolution.MessageFollowRoute is null
        )
        {
            var unavailable = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorState.ActorId}' committed Message Follow route is unavailable."
            );
            return frames
                .Select(frame =>
                    RejectStandaloneActorRelocationFrameAsync(sourceActorRef, frame, unavailable)
                )
                .ToArray();
        }
        var deliveries = new List<Task<bool>>(frames.Count);
        foreach (var frame in frames.OrderBy(static frame => frame.ArrivalIndex))
        {
            using var body = Message.From(frame.Body);
            deliveries.Add(
                ActorMessageFollower.EnqueueTracked(
                    resolution.MessageFollowRoute.Value,
                    frame.SourceNodeRid.Length == 0 ? default : RoutingId.From(frame.SourceNodeRid),
                    frame.SourceSessionRid.Length == 0
                        ? default
                        : RoutingId.From(frame.SourceSessionRid),
                    frame.RequestId,
                    frame.Flags,
                    frame.RouteContext,
                    ZLinkStreamProtocolDefaults.DecodeHeader(frame.Header),
                    body,
                    frame.SourceNodeGeneration,
                    frame.RequestSource
                )
            );
        }
        return deliveries;
    }

    internal ValueTask RestoreStandaloneActorRelocationSourceAsync(
        ZLinkActorRuntimeState actorState,
        string receiverMeshName
    )
    {
        actorState.Handoff.AbortCapture(
            (frame, start) =>
                AdmitActorHandoffFrame(
                    actorState,
                    frame,
                    start,
                    receiverMeshName,
                    restoreSource: true
                )
        );
        return ValueTask.CompletedTask;
    }

    internal async ValueTask FailStandaloneActorRelocationSourceAsync(
        ZLinkActorRuntimeState actorState,
        ZLinkBackendActorRef sourceActorRef
    )
    {
        var frames = actorState.Handoff.ExpireSourceCapture(sourceActorRef);
        var unavailable = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Actor '{actorState.ActorId}' source owner lease expired during relocation."
        );
        await Task.WhenAll(
                frames.Select(frame =>
                    RejectStandaloneActorRelocationFrameAsync(sourceActorRef, frame, unavailable)
                )
            )
            .ConfigureAwait(false);
    }

    private async Task<bool> RejectStandaloneActorRelocationFrameAsync(
        ZLinkBackendActorRef sourceActorRef,
        ZLinkActorHandoffFrame frame,
        ZLinkFrameworkException unavailable
    )
    {
        await ZLinkActorBoundSessionRelay
            .ReplyStaleActorAsync(
                this,
                sourceActorRef,
                frame.SourceNodeRid.Length == 0 ? default : RoutingId.From(frame.SourceNodeRid),
                frame.SourceSessionRid.Length == 0
                    ? default
                    : RoutingId.From(frame.SourceSessionRid),
                frame.RequestId,
                frame.Flags,
                frame.RouteContext.ReplyCapability,
                ZLinkStreamProtocolDefaults.DecodeHeader(frame.Header),
                unavailable,
                CancellationToken.None
            )
            .ConfigureAwait(false);
        // The retained request is terminal; committed source cleanup can proceed.
        return true;
    }

    internal async ValueTask CompleteStandaloneActorRelocationSourceAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState,
        ZLinkBackendActorRef sourceActorRef,
        ZLinkBackendActorRef targetActorRef,
        CancellationToken cancellationToken
    )
    {
        await _actorSessionManager
            .FinalizeMigratedSourceAsync(
                actorState,
                sourceActorRef,
                cancellationToken,
                () =>
                {
                    if (actorState.LiveActivation is { } sourceActivation)
                        sourceActivation.DetachRelocatedPerActorMember(actor, actorState);
                    actorState.BindNativeActorRef(targetActorRef);
                    actorState.FenceRuntimeGeneration();
                    return ValueTask.CompletedTask;
                }
            )
            .ConfigureAwait(false);
    }

    internal ValueTask PrepareStandaloneActorRelocationTargetAsync(
        ZLinkActorRuntimeState actorState,
        string handoffId
    )
    {
        if (
            actorState.Handoff.IsTargetDispatchOpen(handoffId)
            || actorState.Handoff.GetCanonicalMaintenanceDrain(handoffId) is not null
        )
            return ValueTask.CompletedTask;
        _ =
            actorState.Actor
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorState.ActorId}' is not materialized on the relocation target."
            );
        _ = actorState.Handoff.PrepareCanonicalMaintenanceReplay(handoffId);
        return ValueTask.CompletedTask;
    }

    internal async ValueTask CompleteStandaloneActorRelocationTargetAsync(
        ZLinkActorRuntimeState actorState,
        ZLinkActorAuthorityPayload targetAuthority,
        ulong targetAttemptGeneration,
        ZLinkRelocationEnvelope relocationIdentity,
        string handoffId,
        CancellationToken cancellationToken,
        Action? finishTargetStage = null,
        IReadOnlyList<ZLinkActorHandoffFrame>? acceptedFrames = null,
        Action? dispatchOpened = null
    )
    {
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"relocation_target_complete_entry actor={actorState.ActorId} handoff={handoffId}"
        );
        await PrepareStandaloneActorRelocationTargetAsync(actorState, handoffId)
            .ConfigureAwait(false);
        var targetOwner = RequireStandaloneActorTargetOwner();
        var coordinator = CreateStandaloneActorProgressCoordinator(
            targetAuthority,
            targetAttemptGeneration,
            relocationIdentity.AggregateId,
            targetOwner
        );
        var progress = await coordinator
            .ReadAsync(relocationIdentity, targetOwner, cancellationToken)
            .ConfigureAwait(false);
        var relocationId = Guid.ParseExact(handoffId, "N");
        if (progress.Phase.RelocationId != relocationId)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                $"Actor '{actorState.ActorId}' lost its committed relocation phase."
            );
        if (
            progress.Phase.Phase
            is not (
                ZLinkActorRelocationAuthorityPhase.Activated
                or ZLinkActorRelocationAuthorityPhase.Cleaning
                or ZLinkActorRelocationAuthorityPhase.Completed
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                $"Actor '{actorState.ActorId}' target completion phase is not recoverable."
            );
        if (actorState.Handoff.IsTargetDispatchOpen(handoffId))
        {
            await NormalizeAndFinishAsync().ConfigureAwait(false);
            return;
        }

        await ZLinkActorTargetActivation
            .CompleteAsync(
                static () => ValueTask.CompletedTask,
                () =>
                {
                    _ = QueueCanonicalStandaloneActorFrames(
                        actorState,
                        targetAuthority,
                        relocationIdentity,
                        handoffId,
                        progress.Authority,
                        acceptedFrames
                            ?? ZLinkStandaloneActorRelocationRuntime
                                .DecodeAcceptedRecords(
                                    relocationIdentity.Participants.Single().AcceptedJobs
                                )
                                .Select(record => record.Frame)
                                .ToArray()
                    );
                    return ValueTask.CompletedTask;
                },
                static () => ValueTask.CompletedTask,
                () =>
                    FinishRelocationTargetAsync(
                        actorState,
                        targetAuthority.MeshName,
                        handoffId,
                        progress.Authority,
                        cancellationToken
                    ),
                async () =>
                {
                    actorState.Handoff.OpenTransferredActorDispatch(handoffId);
                    dispatchOpened?.Invoke();
                    await NormalizeAndFinishAsync().ConfigureAwait(false);
                }
            )
            .ConfigureAwait(false);

        async ValueTask NormalizeAndFinishAsync()
        {
            await coordinator
                .NormalizeSteadyAsync(
                    relocationIdentity,
                    targetOwner,
                    cancellationToken,
                    Registration.Locations.Options.PollingInterval
                )
                .ConfigureAwait(false);
            finishTargetStage?.Invoke();
            actorState.Handoff.Complete(handoffId);
        }
    }

    internal ZLinkStandaloneActorRelocationProgressCoordinator CreateStandaloneActorProgressCoordinator(
        ZLinkActorAuthorityPayload targetAuthority,
        ulong targetAttemptGeneration,
        Guid relocationId,
        ZLinkLocationOwnerToken targetOwner
    ) =>
        new(
            Registration.Locations.ResolveStore()
                ?? throw new ZLinkConfigurationException(
                    "Standalone Actor relocation requires a Location Store."
                ),
            new ZLinkStandaloneActorRelocationTargetFence(
                relocationId,
                targetAttemptGeneration,
                targetAuthority.NodeRid,
                targetAuthority.NodeGeneration,
                targetOwner
            ),
            LocationLifecycle
        );

    private ZLinkLocationOwnerToken RequireStandaloneActorTargetOwner() =>
        LocationLifecycle?.OwnerToken
        ?? throw new ZLinkConfigurationException(
            "Standalone Actor relocation requires a Location owner lease."
        );

    internal static byte[] EncodeDurableActorReply(
        ulong replyRouteId,
        ReadOnlySpan<byte> replyFrame
    )
    {
        if (replyRouteId == 0)
            throw new ArgumentOutOfRangeException(nameof(replyRouteId));
        var payload = new byte[DurableActorReplyRouteSize + replyFrame.Length];
        System.Buffers.Binary.BinaryPrimitives.WriteUInt64BigEndian(payload, replyRouteId);
        replyFrame.CopyTo(payload.AsSpan(DurableActorReplyRouteSize));
        return payload;
    }
}
