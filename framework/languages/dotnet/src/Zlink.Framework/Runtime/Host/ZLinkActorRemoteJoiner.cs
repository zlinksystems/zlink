using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Host;

internal sealed class ZLinkActorRemoteJoiner(
    ZLinkFrameworkRuntime runtime,
    ZLinkFrameworkRegistration registration,
    IServiceProvider services,
    ZLinkActorSessionManager actorSessionManager
)
{
    internal ValueTask<ZLinkActorJoinResult> JoinEntrySpotAsync(
        ZLinkMeshNodeDescriptor target,
        IZLinkActor actor,
        ZLinkBackendActorRef actorRef,
        ZLinkMessage request,
        ZLinkActorJoinOperationId? operationId,
        CancellationToken cancellationToken,
        DateTimeOffset? absoluteDeadline = null
    )
    {
        if (
            string.IsNullOrEmpty(target.EntrySpotId)
            || target.LifecycleGeneration == 0
            || target.LeaseGeneration <= 0
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                "The selected Entry Spot descriptor is incomplete."
            );
        var snapshot = new ZLinkSpotHandleSnapshot(
            target.MeshName,
            target.Rid,
            target.EntrySpotId,
            target.LifecycleGeneration,
            ZLinkSpotKind.Entry,
            target.LifecycleGeneration,
            target.LifecycleGeneration,
            checked((ulong)target.LeaseGeneration)
        );
        var handle = new ZLinkResolvedSpotHandle(
            snapshot,
            target.DescriptorRevision,
            _ => ValueTask.FromResult<(ZLinkSpotHandleSnapshot Snapshot, ulong Version)?>(null)
        );
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"entry_target_resolved node={target.Rid} spot={target.EntrySpotId} spot_gen={snapshot.Generation} node_gen={snapshot.NodeGeneration} authority_gen={snapshot.AuthorityOwnerGeneration} lease_gen={snapshot.OwnerLeaseGeneration} descriptor_revision={target.DescriptorRevision}"
        );
        var effectiveDeadline =
            absoluteDeadline
            ?? registration.TimeProvider.GetUtcNow() + registration.DefaultRequestTimeout;
        var deadline = (
            Utc: effectiveDeadline,
            Monotonic: registration.TimeProvider.GetElapsedTime(0)
                + RemainingTimeout(effectiveDeadline)
        );
        return SubmitRoutedJoinActorAsync(
            actor,
            actorRef,
            actorSessionManager.GetOrCreateState(actor.Context.ActorId),
            handle,
            request,
            operationId,
            cancellationToken,
            deadline
        );
    }

    public async ValueTask<ZLinkActorJoinResult> JoinAsync(
        ZLinkResolvedSpotHandle target,
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState,
        ZLinkBackendActorRef actorRef,
        ZLinkMessage request,
        ZLinkActorJoinOperationId? operationId,
        CancellationToken cancellationToken,
        (DateTimeOffset Utc, TimeSpan Monotonic) deadline
    )
    {
        using var flow = ZLinkFlowContext.EnterCurrentOrCreate(
            ZLinkFlowOrigin.Application,
            runtime.Flow.CaptureEnabled
        );
        return await SubmitRoutedJoinActorAsync(
                actor,
                actorRef,
                actorState,
                target,
                request,
                operationId,
                cancellationToken,
                deadline
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<ZLinkActorJoinResult> SubmitRoutedJoinActorAsync(
        IZLinkActor actor,
        ZLinkBackendActorRef actorRef,
        ZLinkActorRuntimeState actorState,
        ZLinkResolvedSpotHandle target,
        ZLinkMessage request,
        ZLinkActorJoinOperationId? operationId,
        CancellationToken cancellationToken,
        (DateTimeOffset Utc, TimeSpan Monotonic) deadline
    )
    {
        if (string.IsNullOrWhiteSpace(actorState.ActorType))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actor.Context.ActorId}' does not have an actor type for remote SPOT join."
            );

        var actorType = actorState.ActorType;
        var sourceNode = runtime.GetSpotNodeRuntime(actor.Context.MeshName, actorRef.NodeRid);
        if (!sourceNode.Registration.ActorRelocations.TryGetValue(actorType, out var relocation))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                $"Actor type '{actorType}' relocation policy is not registered on the source node."
            );
        if (relocation.PolicyKind == ZLinkObjectRelocationRegistration.DisabledPolicy)
            throw ZLinkActorRelocationRegistry.CreateDisabledException(relocation);

        var handoffId = Guid.NewGuid().ToString("N");
        return await SubmitRoutedJoinActorCoreAsync(
                sourceNode,
                actor,
                actorRef,
                actorState,
                target,
                request,
                actorType,
                handoffId,
                relocation,
                operationId,
                deadline,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal static async ValueTask<TResult> ExecuteWithDeadlineAsync<TResult>(
        Func<CancellationToken, ValueTask<TResult>> operation,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        TimeProvider? timeProvider = null
    )
    {
        using var timeoutSource = new CancellationTokenSource(
            timeout,
            timeProvider ?? TimeProvider.System
        );
        using var callerCancellation = cancellationToken.UnsafeRegister(
            static state => ((CancellationTokenSource)state!).Cancel(),
            timeoutSource
        );
        try
        {
            return await operation(timeoutSource.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException timeoutError)
            when (!cancellationToken.IsCancellationRequested
                && timeoutSource.IsCancellationRequested
            )
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                $"Actor relocation timed out after {timeout}.",
                innerException: timeoutError
            );
        }
    }

    internal TimeSpan RemainingTimeout(DateTimeOffset absoluteDeadline) =>
        RemainingTimeout(
            registration.TimeProvider.GetElapsedTime(0)
                + (absoluteDeadline - registration.TimeProvider.GetUtcNow())
        );

    internal TimeSpan RemainingTimeout(TimeSpan deadline)
    {
        var remaining = deadline - registration.TimeProvider.GetElapsedTime(0);
        if (remaining <= TimeSpan.Zero)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                "Actor Join deadline elapsed before remote admission.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        return remaining;
    }

    private async ValueTask<ZLinkActorJoinResult> SubmitRoutedJoinActorCoreAsync(
        ZLinkSpotNodeRuntime sourceNode,
        IZLinkActor actor,
        ZLinkBackendActorRef actorRef,
        ZLinkActorRuntimeState actorState,
        ZLinkResolvedSpotHandle target,
        ZLinkMessage request,
        string actorType,
        string handoffId,
        ZLinkObjectRelocationRegistration relocation,
        ZLinkActorJoinOperationId? operationId,
        (DateTimeOffset Utc, TimeSpan Monotonic) deadline,
        CancellationToken cancellationToken
    )
    {
        var authorityStore =
            registration.Locations.ResolveStore()
            ?? throw new InvalidOperationException("Actor handoff requires a location store.");
        var authorityRead = await ExecuteWithDeadlineAsync(
                token =>
                    ReadCaptureAuthorityAsync(
                        authorityStore,
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.Context.ActorId),
                        token
                    ),
                RemainingTimeout(deadline.Monotonic),
                cancellationToken,
                registration.TimeProvider
            )
            .ConfigureAwait(false);
        if (
            authorityRead is not ZLinkAuthorityReadResult.Found authority
            || authority.Snapshot.ObjectGeneration != actorRef.Generation
            || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                authority.Snapshot.Payload.Span,
                out var sourceAuthority
            )
            || sourceAuthority.NodeRid != actorRef.NodeRid
            || sourceAuthority.NodeGeneration == 0
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{actor.Context.ActorId}' authority changed before handoff."
            );
        var precommit = new ZLinkStandaloneActorRelocationPrecommitCoordinator(authorityStore);
        var actorAuthorityOwnerGeneration = authority.Snapshot.AuthorityOwnerGeneration;
        var captureRequired = relocation.PolicyKind == 2;
        var predictedPayloadBytes =
            ZLinkRemoteActorJoinPackets.MeasurePredictedRelocationPayloadBytes(
                request,
                registration.Codecs,
                captureRequired
            );
        var completionTransferred = false;
        TargetAdmissionReservationRoute? targetReservationRoute = null;
        ZLinkAuthoritySnapshot? capturedSourceAuthority = null;
        // Spec 25 §5: source admission seal through the one-way cutover
        // submission terminal, independently of target commit observation.
        var interruption = Diagnostics.ZLinkRelocationInterruptionOperation.Disabled;
        var relocationMetric = ZLinkRuntimeMetrics.CreateRelocation(
            actor.Context.MeshName,
            ZLinkRelocationMetricObjectKind.Actor,
            relocation.PolicyKind != 2
                ? ZLinkRelocationMetricPolicy.Recreate
                : ZLinkRelocationMetricPolicy.Snapshot,
            runtime.Flow,
            actor.Context.ActorId
        );
        try
        {
            ZLinkActorJoinResult result;
            try
            {
                result = await SubmitRoutedJoinActorTransactionAsync(
                        sourceNode,
                        actor,
                        actorRef,
                        actorState,
                        target,
                        request,
                        actorType,
                        handoffId,
                        relocation,
                        authorityStore,
                        precommit,
                        authority.Snapshot,
                        sourceAuthority,
                        actorAuthorityOwnerGeneration,
                        predictedPayloadBytes,
                        operationId,
                        deadline,
                        reservation => targetReservationRoute = reservation,
                        () => interruption.Complete(),
                        snapshot =>
                        {
                            capturedSourceAuthority = snapshot;
                            interruption = runtime.RelocationInterruption.Start(
                                Diagnostics.ZLinkRelocationUnitKind.Actor
                            );
                        },
                        relocationMetric,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception transactionFailure)
            {
                relocationMetric.CompleteSource(
                    null,
                    transactionFailure is OperationCanceledException
                        && runtime.ShutdownToken.IsCancellationRequested
                );
                try
                {
                    await RollbackSourceHandoffAsync(
                            actor,
                            actorState,
                            capturedSourceAuthority is not null,
                            targetReservationRoute,
                            handoffId,
                            precommit,
                            authorityStore,
                            capturedSourceAuthority ?? authority.Snapshot,
                            sourceAuthority,
                            actorRef
                        )
                        .ConfigureAwait(false);
                }
                catch (Exception rollbackFailure)
                {
                    throw new AggregateException(transactionFailure, rollbackFailure);
                }
                throw;
            }
            if (result is ZLinkActorJoinResult.Relayed relayed)
            {
                completionTransferred = true;
                return new ZLinkActorJoinResult.Relayed(async () =>
                {
                    try
                    {
                        var settlement = await relayed.SourceCleanup().ConfigureAwait(false);
                        if (settlement.Outcome == ZLinkSourceSettlement.SourcePreserved)
                            await RollbackSourceHandoffAsync(
                                    actor,
                                    actorState,
                                    capturedSourceAuthority is not null,
                                    targetReservationRoute,
                                    handoffId,
                                    precommit,
                                    authorityStore,
                                    settlement.Snapshot
                                        ?? throw new ZLinkRelocationDataLostException(
                                            "Source Preserve did not return confirmed authority."
                                        ),
                                    sourceAuthority,
                                    actorRef,
                                    sourcePreserved: true
                                )
                                .ConfigureAwait(false);
                        relocationMetric.CompleteSource(settlement.Outcome);
                        return settlement;
                    }
                    catch (Exception error)
                    {
                        relocationMetric.CompleteSource(
                            null,
                            error is OperationCanceledException
                                && runtime.ShutdownToken.IsCancellationRequested
                        );
                        throw;
                    }
                    finally
                    {
                        ZLinkFrameworkRuntime.CompleteSessionRelocation(
                            sourceNode.Node,
                            Guid.ParseExact(targetReservationRoute?.HandoffId ?? handoffId, "N")
                        );
                    }
                });
            }
            await RollbackSourceHandoffAsync(
                    actor,
                    actorState,
                    capturedSourceAuthority is not null,
                    targetReservationRoute,
                    handoffId,
                    precommit,
                    authorityStore,
                    capturedSourceAuthority ?? authority.Snapshot,
                    sourceAuthority,
                    actorRef
                )
                .ConfigureAwait(false);
            relocationMetric.CompleteSource(null);

            return result;
        }
        finally
        {
            if (!completionTransferred)
                ZLinkFrameworkRuntime.CompleteSessionRelocation(
                    sourceNode.Node,
                    Guid.ParseExact(targetReservationRoute?.HandoffId ?? handoffId, "N")
                );
        }
    }

    private async ValueTask RollbackSourceHandoffAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState,
        bool sourceCaptureStarted,
        TargetAdmissionReservationRoute? targetReservationRoute,
        string handoffId,
        ZLinkStandaloneActorRelocationPrecommitCoordinator precommit,
        IZLinkLocationRepository authorityStore,
        ZLinkAuthoritySnapshot sourceAuthoritySnapshot,
        ZLinkActorAuthorityPayload sourceAuthority,
        ZLinkBackendActorRef sourceActorRef,
        bool sourcePreserved = false
    )
    {
        using var sourceStop = runtime.CreateSourceStopDeadline();
        var stopDeadline = sourceStop.Token;
        try
        {
            if (sourceCaptureStarted)
            {
                var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.Context.ActorId);
                var relocationId = Guid.ParseExact(
                    targetReservationRoute?.HandoffId ?? handoffId,
                    "N"
                );
                var authority = await authorityStore
                    .ReadAuthorityAsync(key, stopDeadline)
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
                        .AbortSourceAsync(key, relocationId, stopDeadline)
                        .ConfigureAwait(false);
                    if (
                        !ZLinkStandaloneActorRelocationPrecommitCoordinator.IsExactSourceAuthority(
                            new ZLinkAuthorityReadResult.Found(restored),
                            sourceAuthoritySnapshot,
                            sourceAuthority,
                            requireStoreVersion: false
                        )
                    )
                        throw new ZLinkRelocationDataLostException(
                            "Actor source authority changed during precommit abort."
                        );
                    await runtime.RecordAuthorityWriteAsync(key, restored).ConfigureAwait(false);
                    sourcePreserved = true;
                }
                else if (
                    !ZLinkStandaloneActorRelocationPrecommitCoordinator.IsExactSourceAuthority(
                        authority,
                        sourceAuthoritySnapshot,
                        sourceAuthority,
                        requireStoreVersion: true
                    )
                )
                    throw new ZLinkRelocationDataLostException(
                        "Actor source authority changed before rollback."
                    );
            }
            if (targetReservationRoute is { } reservation)
                await AbortTargetReservationBestEffortAsync(reservation, stopDeadline)
                    .ConfigureAwait(false);
            if (sourceCaptureStarted)
                stopDeadline.ThrowIfCancellationRequested();
        }
        catch (Exception error) when (stopDeadline.IsCancellationRequested)
        {
            throw ZLinkAuthorityUnsettledAtStopException.ClassifyStopFailure(
                sourcePreserved,
                error
            );
        }
        List<Exception>? failures = null;
        if (sourceCaptureStarted)
        {
            if (
                runtime.LocationLifecycle?.IsOwnerLeaseValid(
                    new ZLinkLocationOwnerToken(
                        sourceAuthoritySnapshot.OwnerId,
                        sourceAuthoritySnapshot.OwnerLeaseGeneration
                    )
                ) != true
            )
            {
                await runtime
                    .FailStandaloneActorRelocationSourceAsync(actorState, sourceActorRef)
                    .ConfigureAwait(false);
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actor.Context.ActorId}' source owner lease expired during relocation."
                );
            }
            try
            {
                await runtime
                    .RestoreStandaloneActorRelocationSourceAsync(
                        actorState,
                        sourceAuthority.MeshName
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                (failures ??= []).Add(exception);
            }
        }

        await AbortBoundSessionRouteSealBestEffortAsync(
                actor.Context.ActorId,
                actorState,
                targetReservationRoute?.HandoffId ?? handoffId
            )
            .ConfigureAwait(false);
        if (failures is { Count: > 0 })
            throw new AggregateException("Actor handoff source rollback failed.", failures);
    }

    private async ValueTask<ZLinkActorJoinResult> SubmitRoutedJoinActorTransactionAsync(
        ZLinkSpotNodeRuntime sourceNode,
        IZLinkActor actor,
        ZLinkBackendActorRef actorRef,
        ZLinkActorRuntimeState actorState,
        ZLinkResolvedSpotHandle target,
        ZLinkMessage request,
        string actorType,
        string handoffId,
        ZLinkObjectRelocationRegistration relocation,
        IZLinkLocationRepository authorityStore,
        ZLinkStandaloneActorRelocationPrecommitCoordinator precommit,
        ZLinkAuthoritySnapshot sourceAuthoritySnapshot,
        ZLinkActorAuthorityPayload sourceAuthority,
        ulong actorAuthorityOwnerGeneration,
        long predictedPayloadBytes,
        ZLinkActorJoinOperationId? operationId,
        (DateTimeOffset Utc, TimeSpan Monotonic) deadline,
        Action<TargetAdmissionReservationRoute> setTargetReservation,
        Action markCutoverTerminal,
        Action<ZLinkAuthoritySnapshot> markSourceCaptureStarted,
        ZLinkRuntimeMetrics.ZLinkRelocationMetricOperation relocationMetric,
        CancellationToken cancellationToken
    )
    {
        var sourceSpotId = ResolveSourceSpotId(sourceAuthority);

        var admissionDeadline = deadline.Utc;
        var canonicalRequest = CreateCanonicalActorJoinRequest(
            actorRef,
            sourceAuthority,
            sourceAuthoritySnapshot,
            target.Snapshot,
            request
        );
        var canonicalTransport = sourceNode.Node as IZLinkBackendCanonicalActorJoin;
        if (
            canonicalTransport is not null
            && HasCanonicalActorJoinAuthorityFence(canonicalRequest)
            && sourceNode.Node is IZLinkBackendAuthorityObserver observer
        )
        {
            // Match the existing router-channel path: it records the exact
            // Location-resolved Spot fence before any service-wire send.
            observer.ObserveSpotAuthority(
                canonicalRequest.TargetNodeRid,
                canonicalRequest.TargetSpotId,
                canonicalRequest.TargetSpotGeneration,
                canonicalRequest.TargetNodeGeneration,
                canonicalRequest.TargetAuthorityOwnerGeneration,
                canonicalRequest.TargetOwnerLeaseGeneration
            );
        }

        var admission = await ZLinkSpotHandleRequestExecution
            .ExecuteAsync(
                target,
                async snapshot =>
                {
                    var canonicalAdmission =
                        canonicalTransport is not null
                        && canonicalTransport.CanRequestCanonicalActorJoin(canonicalRequest)
                            ? await TryRequestCanonicalAdmissionAsync(
                                    canonicalTransport,
                                    canonicalRequest,
                                    predictedPayloadBytes,
                                    RemainingTimeout(deadline.Monotonic),
                                    cancellationToken
                                )
                                .ConfigureAwait(false)
                            : null;
                    handoffId = canonicalAdmission?.HandoffId ?? handoffId;
                    if (canonicalAdmission is { } selectedCanonical)
                        return (Snapshot: snapshot, Reply: selectedCanonical.Reply);
                    var requestTimeout = RemainingTimeout(deadline.Monotonic);
                    var admissionHeader = ZLinkClientCallCodec.CreateEnvelope(
                        registration.TimeProvider,
                        ZLinkMessageKind.Request,
                        snapshot.RouterChannelId,
                        ZLinkRemoteActorJoinPackets.AdmissionPacketName,
                        requestTimeout
                    );
                    var admissionParts = ZLinkRemoteActorJoinPackets.EncodeAdmissionRequest(
                        admissionHeader,
                        actor.Context.ActorId,
                        actorType,
                        handoffId,
                        admissionDeadline,
                        sourceSpotId,
                        actorRef.NodeRid,
                        request,
                        registration.Codecs,
                        actorRef.Generation,
                        actorAuthorityOwnerGeneration,
                        predictedPayloadBytes,
                        (ulong)snapshot.Generation,
                        snapshot.AuthorityOwnerGeneration
                    );
                    IReadOnlyList<ReadOnlyMemory<byte>> wire;
                    try
                    {
                        wire = admissionParts
                            .Select(static part => (ReadOnlyMemory<byte>)part.ToArray())
                            .ToArray();
                    }
                    finally
                    {
                        ZLinkMessageParts.DisposeAll(admissionParts);
                    }
                    var requestAdmission = new ZLinkRequestAdmission();
                    var replyParts = await runtime
                        .RequestToSpotViaRouterChannelAsync(
                            snapshot.RouterChannelId,
                            snapshot.NodeRid,
                            snapshot.SpotId,
                            (ulong)snapshot.Generation,
                            snapshot.NodeGeneration,
                            snapshot.AuthorityOwnerGeneration,
                            snapshot.OwnerLeaseGeneration,
                            ZLinkRawRouterServicePort.CreateMessages(wire),
                            RemainingTimeout(deadline.Monotonic),
                            cancellationToken,
                            requestAdmission: requestAdmission
                        )
                        .ConfigureAwait(false);
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"admit_reply_received actor={actor.Context.ActorId}"
                    );
                    var reply = ZLinkRemoteActorJoinPackets.DecodeAdmissionReplyAndDispose(
                        replyParts,
                        actor.Context.ActorId,
                        snapshot.SpotId
                    );
                    return (Snapshot: snapshot, Reply: reply);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        var targetNodeRid = admission.Snapshot.NodeRid;
        var targetSpotId = admission.Snapshot.SpotId;
        var routerChannelId = admission.Snapshot.RouterChannelId;
        var admissionReply = admission.Reply;
        if (!admissionReply.Accepted)
        {
            var admissionReplyMessage = ZLinkRemoteActorJoinPackets.DecodeAdmissionReplyPayload(
                admissionReply,
                registration.Codecs
            );
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"source_rejected site={1} token_empty={{string.IsNullOrEmpty(admissionReply.ReservationToken)}}"
            );
            Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                $"actor_join_rejected site=remote_admission"
            );
            return new ZLinkActorJoinResult.Rejected(admissionReplyMessage);
        }
        if (
            string.IsNullOrEmpty(admissionReply.ReservationToken)
            || admissionReply.ReservedPayloadBytes != predictedPayloadBytes
            || admissionReply.TargetNodeRid is null
            || !admissionReply.TargetNodeRid.AsSpan().SequenceEqual(targetNodeRid.ToBytes())
            || admissionReply.TargetNodeGeneration == 0
            || admissionReply.TargetSpotGeneration != (ulong)admission.Snapshot.Generation
            || actorAuthorityOwnerGeneration is 0 or > long.MaxValue
            || admissionReply.TargetAuthorityOwnerGeneration is 0 or > long.MaxValue
            || admissionReply.TargetAuthorityOwnerGeneration != actorAuthorityOwnerGeneration
            || admissionReply.TargetSpotAuthorityOwnerGeneration
                != admission.Snapshot.AuthorityOwnerGeneration
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                $"Actor '{actor.Context.ActorId}' target returned an invalid relocation reservation."
            );
        var targetReservation = new ZLinkActorRelocationReservation(
            admissionReply.ReservationToken,
            admissionReply.ReservedPayloadBytes,
            targetNodeRid,
            admissionReply.TargetNodeGeneration,
            admissionReply.TargetSpotGeneration,
            admissionReply.TargetAuthorityOwnerGeneration,
            admissionReply.TargetSpotAuthorityOwnerGeneration,
            admissionReply.ReceiveChunkLimitBytes
        );
        setTargetReservation(
            new TargetAdmissionReservationRoute(
                actor.Context.ActorId,
                handoffId,
                targetReservation.Token,
                targetNodeRid,
                targetSpotId,
                targetReservation.TargetSpotGeneration,
                targetReservation.TargetNodeGeneration,
                targetReservation.TargetSpotAuthorityOwnerGeneration,
                admission.Snapshot.OwnerLeaseGeneration,
                routerChannelId
            )
        );
        var sourceCancellationToken = cancellationToken;
        var submitPrepare = await ExecuteWithDeadlineAsync(
                PrepareRelocationAsync,
                RemainingTimeout(deadline.Monotonic),
                cancellationToken,
                registration.TimeProvider
            )
            .ConfigureAwait(false);

        return await submitPrepare().ConfigureAwait(false);

        async ValueTask<Func<ValueTask<ZLinkActorJoinResult>>> PrepareRelocationAsync(
            CancellationToken cancellationToken
        )
        {
            var authorityRecheck = await authorityStore
                .ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.Context.ActorId),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                authorityRecheck is not ZLinkAuthorityReadResult.Found currentAuthority
                || currentAuthority.Snapshot.ObjectGeneration != actorRef.Generation
                || currentAuthority.Snapshot.AuthorityOwnerGeneration
                    != actorAuthorityOwnerGeneration
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Actor '{actor.Context.ActorId}' authority changed during relocation preflight."
                );
            sourceAuthoritySnapshot = currentAuthority.Snapshot;
            var hasBoundSession = actorState.TryGetBoundSession(out var boundSession);
            //  The seal branch is conditional, so its trace being absent means
            //  "skipped" just as often as "never reached". Record the condition.
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"preflight_done actor={actor.Context.ActorId} has_bound_session={hasBoundSession}"
            );
            if (hasBoundSession && boundSession.SessionNodeRid is null)
                boundSession = boundSession with { SessionNodeRid = actorRef.NodeRid };
            //  The relocation coordinator fence (owner/lease/node/store-version)
            //  is required on every saved Join. Session sealing and the
            //  corresponding stream binding depend on hasBoundSession.
            var sessionRelocationContext = ZLinkSessionRelocationContext.Create(
                Guid.ParseExact(handoffId, "N"),
                currentAuthority.Snapshot.OwnerId,
                checked((ulong)currentAuthority.Snapshot.OwnerLeaseGeneration),
                sourceAuthority.NodeRid,
                sourceAuthority.NodeGeneration,
                currentAuthority.Snapshot.StoreVersion
            );
            if (hasBoundSession)
            {
                boundSession = boundSession with
                {
                    BindingGeneration =
                        boundSession.BindingGeneration == 0 ? 1 : boundSession.BindingGeneration,
                    ObjectGeneration = actorRef.Generation,
                    AuthorityOwnerGeneration = actorAuthorityOwnerGeneration,
                    SessionOwnerNodeGeneration =
                        boundSession.SessionOwnerNodeGeneration == 0
                            ? ResolveSessionOwnerNodeGeneration(
                                boundSession.SessionNodeRid ?? actorRef.NodeRid
                            )
                            : boundSession.SessionOwnerNodeGeneration,
                };
                hasBoundSession = await SealBoundSessionRouteAsync(
                        actor.Context.ActorId,
                        actorRef.NodeRid,
                        boundSession,
                        sessionRelocationContext,
                        targetNodeRid,
                        targetReservation.TargetNodeGeneration,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (hasBoundSession)
                {
                    actorState.RememberSourceSessionRelocation(handoffId, sessionRelocationContext);
                    actorState.BindSession(
                        boundSession.SessionNodeRid,
                        boundSession.SessionRid,
                        boundSession.BindingToken,
                        boundSession.BindingGeneration,
                        boundSession.ObjectGeneration,
                        boundSession.AuthorityOwnerGeneration,
                        boundSession.MeshName,
                        boundSession.TargetNodeGeneration,
                        boundSession.OwnerLeaseGeneration,
                        boundSession.SessionOwnerNodeGeneration,
                        boundSession.AcceptedHighWater,
                        boundSession.SessionOwnerId,
                        boundSession.SessionOwnerLeaseGeneration
                    );
                }
            }

            ZLinkCapturedActorRelocationState relocationState;
            relocationMetric.Start();
            _ = await actorState.BeginHandoffCaptureAsync(cancellationToken).ConfigureAwait(false);
            markSourceCaptureStarted(sourceAuthoritySnapshot);
            relocationState = await CaptureRelocationStateAsync(
                    relocation,
                    actor,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                relocationState.Payload.LongLength
                > ZLinkRemoteActorJoinPackets.SnapshotApplicationStateReservationBytes
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    $"Actor '{actor.Context.ActorId}' relocation adapter returned more than 64 MiB."
                );

            // A locally bound session records no SessionNodeRid (null means "this
            // node"); the join commit crosses nodes, so the target must receiver
            // the concrete session node rid — the actor's current owner node — or
            // its pushes can never route back to the session.
            //  Spec 30 §11: the SafeToShutdown obligation starts at seal, not
            //  at cutover — waiting until cutover would let a
            //  shutdown query race the seal-to-cutover window. Attaching the
            //  token in the same locked call as the seal itself closes the
            //  window where a status read could observe the seal without the
            //  obligation counted, or an abort could race the attach.
            var sourceUserSpot = actorState.LiveActivation;
            var leave = new ZLinkActorSessionRegistry.SourceMembershipNotice(
                (actorRef.ActorId, actorRef.Generation),
                (sourceAuthority.CurrentSpotId, sourceAuthority.CurrentSpotGeneration),
                currentAuthority.Snapshot.AuthorityOwnerGeneration,
                targetNodeRid,
                targetReservation.TargetNodeGeneration,
                actor,
                sourceUserSpot,
                sourceUserSpot is null
                    ? runtime
                        .GetSpotNodeRuntime(actor.Context.MeshName, actorRef.NodeRid)
                        .EntrySpotActivation
                    : null,
                deadline.Monotonic
            );
            await actorSessionManager
                .SealSourceMembershipNoticeAsync(
                    leave,
                    actorState.Handoff,
                    runtime.BeginPendingRelocationUnit()
                )
                .ConfigureAwait(false);
            var committedFrames = actorState.Handoff.SnapshotFrames();
            var relocationId = Guid.ParseExact(handoffId, "N");
            var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.Context.ActorId);
            // The immutable root cannot contain its own reference, checksum, or
            // digest. Recovery persists this exact sentinel; startup verifies the
            // real root against the published authority instead.
            var pendingReference = new ZLinkRelocationManifestReference(
                ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
                0,
                relocationId,
                1,
                new byte[32]
            );
            var requestTemplate = ZLinkRemoteActorJoinPackets.CreateJoinRequest(
                actor.Context.ActorId,
                actorType,
                handoffId,
                sourceSpotId,
                actorRef.NodeRid,
                actorRef.Generation,
                actorAuthorityOwnerGeneration,
                boundSession.SessionNodeRid,
                boundSession.SessionRid,
                relocationState.ContentType,
                pendingReference,
                request,
                registration.Codecs,
                hasBoundSession ? boundSession : null,
                targetReservation,
                sessionRelocationContext,
                actorNodeGeneration: currentAuthority
                    .Snapshot
                    .Allocation
                    .DescriptorLifecycleGeneration,
                expectedOwnerLeaseGeneration: checked(
                    (ulong)currentAuthority.Snapshot.OwnerLeaseGeneration
                ),
                targetAttemptGeneration: ZLinkStandaloneActorRelocationRuntime.InitialTargetAttemptGeneration
            );
            var recoveryOperation = operationId ?? ZLinkDeferredActorJoin.CreateOperationId();
            var recovery = new ZLinkActorRelocationRecoveryRecord(
                requestTemplate,
                targetSpotId,
                targetNodeRid.ToBytes().ToArray(),
                targetReservation.TargetNodeGeneration,
                targetReservation.TargetSpotGeneration,
                targetReservation.TargetAuthorityOwnerGeneration,
                recoveryOperation.High,
                recoveryOperation.Low,
                operationId is null
                    ? null
                    : admissionReply.RecoveryReplyContentType ?? admissionReply.ReplyContentType,
                operationId is null ? [] : admissionReply.Reply,
                CompletionRequested: operationId.HasValue
            );
            var targetDescriptor = (
                await authorityStore
                    .ListAllMeshNodesAsync(sourceAuthority.MeshName, cancellationToken)
                    .ConfigureAwait(false)
            ).SingleOrDefault(descriptor => descriptor.Rid == targetNodeRid);
            if (
                targetDescriptor is null
                || targetDescriptor.LifecycleGeneration != targetReservation.TargetNodeGeneration
                || targetDescriptor.LeaseGeneration <= 0
                || string.IsNullOrWhiteSpace(targetDescriptor.OwnerId)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actor.Context.ActorId}' target owner fence changed before root preparation."
                );
            var targetActor = new ZLinkBackendActorRef(
                targetNodeRid,
                actor.Context.ActorId,
                actorRef.Generation
            );
            var acceptedRecords = committedFrames
                .Select(frame => new ZLinkActorAcceptedRecord(
                    frame,
                    frame.RequestSource
                        ?? throw new ZLinkRelocationDataLostException(
                            $"Actor '{actor.Context.ActorId}' accepted journal lost its source fence."
                        ),
                    targetActor
                ))
                .ToArray();
            var destination = new ZLinkStandaloneActorRelocationDestination(
                targetSpotId,
                targetReservation.TargetSpotGeneration,
                admission.Snapshot.SpotKind,
                targetNodeRid,
                targetReservation.TargetNodeGeneration,
                sourceAuthority.MeshName,
                new ZLinkLocationOwnerToken(
                    targetDescriptor.OwnerId,
                    targetDescriptor.LeaseGeneration
                )
            );
            var precommitSnapshot = await precommit
                .BeginPreparingAsync(
                    currentAuthority.Snapshot,
                    sourceAuthority,
                    relocationId,
                    registration.ApplicationVersion,
                    cancellationToken,
                    runtime.ForceStopToken
                )
                .ConfigureAwait(false);
            var relocationEnvelope = ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                precommitSnapshot,
                sourceAuthority,
                destination,
                relocationId,
                relocationState.Payload,
                acceptedRecords,
                hasBoundSession
                    ? ZLinkRemoteActorJoinPackets.DecodeBoundSessionRoute(requestTemplate)
                    : default,
                recovery,
                relocationState.ContentType
                == ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType
                    ? ZLinkObjectMaintenancePolicyKind.Snapshot
                    : ZLinkObjectMaintenancePolicyKind.Recreate
            );
            var initialEnvelope = ZLinkCanonicalActorRelocationWriter.CreateInitial(
                relocationEnvelope,
                registration.ApplicationVersion
            );
            //  Direct transfer (spec 28 §4.2): the encoded envelope stays in
            //  source memory and is streamed as relocationState chunks — the
            //  Relocation Store holds no handoff payload.
            //  Spec 28 direct transfer: clamp to the target's advertised
            //  receive-chunk-limit in addition to this node's own configured
            //  chunk limit.
            var effectiveChunkLimit = ZLinkRemoteActorJoinPackets.EffectiveDirectTransferChunkLimit(
                registration.Locations.Options.RelocationPayloadChunkLimit,
                targetReservation.ReceiveChunkLimitBytes
            );
            var transferPayload = ZLinkRelocationTransferPayload.Create(
                initialEnvelope,
                effectiveChunkLimit
            );
            precommitSnapshot = await precommit
                .CaptureAsync(
                    precommitSnapshot,
                    initialEnvelope,
                    cancellationToken,
                    runtime.ForceStopToken
                )
                .ConfigureAwait(false);
            if (sourceNode.Node is not IZLinkBackendCanonicalRelocation canonical)
                throw new ZLinkConfigurationException(
                    "The source MeshNode does not support canonical relocation commands."
                );
            //  The Coordinator fence (owner/lease/node/StoreVersion) is a single
            //  pre-precommit value shared by the durable Join recovery record
            //  (sessionRelocationContext above) and this command-40 Prepare —
            //  never the post-BeginPreparing/post-Capture precommitSnapshot,
            //  whose StoreVersion has already moved past what saved Join work carries. The
            //  cpp reference source builds exactly one `coordinator` from the
            //  pre-precommit authority snapshot and reuses it for both wire
            //  messages (mesh_node_runtime_relocation.cpp's relocate_application_actor).
            //  ObjectGeneration/AuthorityOwnerGeneration/OwnerId/LeaseGeneration
            //  are unaffected by this swap: BeginPreparingAsync/CaptureAsync
            //  preserve them (ZLinkAuthorityGenerationTransition.Preserve) and
            //  only rotate Payload/StoreVersion.
            var prepare = ZLinkStandaloneActorRelocationRuntime.CreatePrepare(
                currentAuthority.Snapshot,
                sourceAuthority,
                targetDescriptor,
                initialEnvelope,
                transferPayload,
                registration.ApplicationVersion,
                deadline.Utc
            );
            // The sender operation owns PREPARE's deadline. The preflight timer
            // ends before starting it; settlement retains its transaction deadline.
            return async () =>
            {
                if (hasBoundSession)
                    await runtime
                        .ConfirmSessionOrderAsync(
                            actor.Context.ActorId,
                            actorRef.NodeRid,
                            boundSession,
                            sessionRelocationContext,
                            targetNodeRid,
                            targetReservation.TargetNodeGeneration,
                            sourceCancellationToken
                        )
                        .ConfigureAwait(false);
                var requestAdmission = new ZLinkRequestAdmission();
                var relayReady = false;
                ZLinkFrameworkErrorKind? preReadyUnknownFailureKind = null;
                try
                {
                    _ = await canonical
                        .PrepareCanonicalRelocationAsync(
                            targetNodeRid,
                            prepare,
                            transferPayload,
                            RemainingTimeout(deadline.Monotonic),
                            sourceCancellationToken,
                            requestAdmission
                        )
                        .ConfigureAwait(false);
                    relayReady = true;
                }
                catch (Exception error)
                    when (requestAdmission.IsAdmitted
                        && error is not ZLinkFrameworkException { FrameworkFailureCode: not 0 }
                    )
                {
                    // §9: the admitted request has no matching terminal. Record the first
                    // cause before Preserve so authority settlement completes with it.
                    preReadyUnknownFailureKind = ClassifyPreReadyUnknownFailure(error);
                    ZLinkFrameworkDebugLog.TaskFailure("actor-join-prepare-unknown", error);
                }
                return new ZLinkActorJoinResult.Relayed(() =>
                {
                    var remaining =
                        deadline.Monotonic - registration.TimeProvider.GetElapsedTime(0);
                    return ExecuteWithDeadlineAsync(
                        token =>
                            SettleSourceCleanupAsync(relayReady, preReadyUnknownFailureKind, token),
                        remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero,
                        relayReady ? sourceCancellationToken : runtime.ShutdownToken,
                        registration.TimeProvider
                    );
                });
            };

            async ValueTask<ZLinkSourceSettlementResult> SettleSourceCleanupAsync(
                bool relayReady,
                ZLinkFrameworkErrorKind? preReadyUnknownFailureKind,
                CancellationToken cancellationToken
            )
            {
                var commitBoundary = actorState.Handoff.FreezeCaptureCommitBoundary();
                Func<CancellationToken, ValueTask>? submitBoundary = null;
                if (relayReady)
                {
                    var cutoverRecords = commitBoundary
                        .Frames.Select(frame => new ZLinkActorAcceptedRecord(
                            frame,
                            frame.RequestSource
                                ?? throw new ZLinkRelocationDataLostException(
                                    $"Actor '{actor.Context.ActorId}' accepted journal lost its source fence."
                                ),
                            targetActor
                        ))
                        .ToArray();
                    //  Spec 28 §4.4: the pre-boundary relay batch is encoded once so the
                    //  cutover boundary CRC covers exactly the relayed bytes.
                    var boundaryData = cutoverRecords
                        .Skip(acceptedRecords.Length)
                        .Select(accepted => new ZLinkServiceWireCodec.RelocationDataRecord(
                            prepare.RelocationId,
                            prepare.TargetAttemptGeneration,
                            prepare.Coordinator,
                            ZLinkRelocationRole.Source,
                            prepare.Object,
                            ZLinkCanonicalActorAcceptedJournal.Encode(accepted, actorRef)
                        ))
                        .ToArray();
                    var cutover = new ZLinkServiceWireCodec.RelocationCutoverRecord(
                        prepare.RelocationId,
                        prepare.TargetAttemptGeneration,
                        prepare.Coordinator,
                        ZLinkRelocationRole.Source,
                        prepare.Object,
                        checked((ulong)boundaryData.Length),
                        ZLinkRelocationBoundaryBatch.EncodeAndComputeChecksum(boundaryData)
                    );
                    submitBoundary = token =>
                        ZLinkStandaloneActorRelocationRuntime.SubmitBoundaryAsync(
                            canonical,
                            targetNodeRid,
                            boundaryData,
                            cutover,
                            token,
                            markCutoverTerminal
                        );
                }
                var sourceOwner = new ZLinkLocationOwnerToken(
                    sourceAuthoritySnapshot.OwnerId,
                    sourceAuthoritySnapshot.OwnerLeaseGeneration
                );
                ZLinkSourceSettlementResult settlement;
                using var sourceStop = runtime.CreateSourceStopDeadline();
                try
                {
                    settlement = await ZLinkStandaloneActorRelocationRuntime
                        .SettleSourceAsync(
                            authorityStore,
                            authorityKey,
                            sourceAuthoritySnapshot,
                            relocationId,
                            targetDescriptor,
                            deadline.Monotonic,
                            () => runtime.LocationLifecycle?.IsOwnerLeaseValid(sourceOwner) == true,
                            submitBoundary,
                            registration.Locations.Options.PollingInterval,
                            cancellationToken,
                            () => sourceNode.Node.ObservePeerRoute(targetNodeRid),
                            sourceStop.Token,
                            (
                                leave,
                                () =>
                                    actorSessionManager.ObserveSourceMembershipReceiptAsync(leave),
                                // No Location lifecycle means no owner admission lease, so settlement
                                // treats the source as lease-expired instead of waiting for evidence.
                                () =>
                                    runtime.LocationLifecycle is { } lifecycle
                                        ? lifecycle.GetOwnerAdmissionDeadlineAsync(
                                            sourceOwner,
                                            registration.TimeProvider
                                        )
                                        : ValueTask.FromResult<TimeSpan?>(null),
                                registration.TimeProvider
                            ),
                            preserveImmediately: !relayReady
                        )
                        .ConfigureAwait(false);
                }
                catch (ZLinkAuthorityUnsettledAtStopException stopFailure)
                    when (stopFailure.Reason
                        == ZLinkAuthorityStopFailureReason.SourcePreservedCleanupFailed
                    )
                {
                    actorSessionManager.DiscardSourceMembershipNotice(leave);
                    var preservedKind =
                        preReadyUnknownFailureKind ?? ZLinkFrameworkErrorKind.DeadlineExceeded;
                    if (stopFailure.PreserveFailureKind != preservedKind)
                        throw stopFailure.WithPreserveFailureKind(preservedKind);
                    throw;
                }
                catch
                {
                    actorSessionManager.DiscardSourceMembershipNotice(leave);
                    throw;
                }
                //  Relocation flow §4.4 & §9: a confirmed Preserve returns the retained
                //  work to the source (the caller's rollback); an expired source
                //  lease ends the unit without reopening its dispatch.
                if (settlement.Outcome == ZLinkSourceSettlement.SourcePreserved)
                {
                    await runtime
                        .RecordAuthorityWriteAsync(
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.Context.ActorId),
                            settlement.Snapshot!
                        )
                        .ConfigureAwait(false);
                    return settlement with
                    {
                        PreserveFailureKind =
                            preReadyUnknownFailureKind ?? ZLinkFrameworkErrorKind.DeadlineExceeded,
                    };
                }
                relocationMetric.CompleteSource(settlement.Outcome);
                if (settlement.Outcome == ZLinkSourceSettlement.SourceLeaseExpired)
                {
                    actorState.ForgetSourceSessionRelocation(handoffId);
                    actorSessionManager.DiscardSourceMembershipNotice(leave);
                    await runtime
                        .FailStandaloneActorRelocationSourceAsync(actorState, actorRef)
                        .ConfigureAwait(false);
                    return settlement;
                }
                ZLinkActorHandoffFrames.CompleteBoundRequests(commitBoundary.Frames);
                var resultActorRef = targetActor;
                var trailingFrames = actorState.Handoff.CutoverCaptureToMessageFollow(
                    commitBoundary.Frames.Count,
                    actorRef,
                    resultActorRef,
                    routerChannelId,
                    sourceAuthority.NodeGeneration,
                    admission.Snapshot.NodeGeneration,
                    actorAuthorityOwnerGeneration,
                    settlement.Snapshot?.AuthorityOwnerGeneration,
                    // The Follow fence names the owner lease the source held for this
                    // relocation (the token settlement checked), like the retire path
                    // (ZLinkSpotRetireScheduler: activeInventory.SourceOwner), so a missing
                    // or since-renewed Location lifecycle cannot change it.
                    checked((ulong)sourceOwner.LeaseGeneration),
                    admission.Snapshot.OwnerLeaseGeneration,
                    registration.Locations.Options.MessageFollowDuration,
                    registration.Locations.Options.RelocationCutoverWaitTimeout
                );
                await actorSessionManager
                    .ConfirmSourceMembershipCommitAsync(leave)
                    .ConfigureAwait(false);
                var trailingDeliveries = runtime.RelayStandaloneActorRelocationTrailing(
                    actorState,
                    actorRef,
                    trailingFrames
                );
                if (
                    trailingDeliveries.Count != 0
                    && (await Task.WhenAll(trailingDeliveries).ConfigureAwait(false)).Any(
                        static delivered => !delivered
                    )
                )
                    throw new ZLinkRelocationDataLostException(
                        $"Actor '{actor.Context.ActorId}' could not deliver its pre-cutover Message Follow backlog."
                    );
                if (
                    !runtime.TryRunDetached(
                        "actor-source-handoff-cleanup",
                        async shutdownToken =>
                        {
                            await FinalizeCommittedSourceHandoffAsync(
                                    actorState,
                                    actorRef,
                                    resultActorRef,
                                    sourceAuthoritySnapshot,
                                    shutdownToken
                                )
                                .ConfigureAwait(false);
                            runtime.LogActorHandoff(
                                $"source_handoff_completed actor={actor.Context.ActorId}"
                            );
                        }
                    )
                )
                    runtime.LogActorHandoff(
                        $"source_handoff_schedule_rejected actor={actor.Context.ActorId}"
                    );
                actorState.ForgetSourceSessionRelocation(handoffId);
                return settlement;
            }
        }
    }

    internal static async ValueTask WaitForTargetCleanupAsync(
        Task terminal,
        Func<bool> shuttingDown,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await terminal.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (terminal.IsCanceled)
        {
            throw new ZLinkFrameworkException(
                shuttingDown()
                    ? ZLinkFrameworkErrorKind.ShuttingDown
                    : ZLinkFrameworkErrorKind.Unavailable,
                "The target stopped before the previous relocation was cleared."
            );
        }
    }

    private async ValueTask<ZLinkAuthorityReadResult> ReadCaptureAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken
    )
    {
        var read = await store.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
        if (read is not ZLinkAuthorityReadResult.Found found)
            return read;

        var target = services.GetService<ZLinkSpotRetireTargetRuntime>();
        // A member may already be clear while another participant still holds the Join.
        var terminal = target?.FindPendingTargetTerminal(key, found.Snapshot);
        if (terminal is null)
        {
            if (ZLinkAuthorityRelocation.FinishingTarget(found.Snapshot) is not { } previous)
                return read;
            terminal =
                runtime.StandaloneActorRelocationRuntime.FindTargetTerminal(previous, key)
                ?? target?.FindTargetTerminal(previous, key);
        }
        if (terminal is not null)
            await WaitForTargetCleanupAsync(
                    terminal,
                    () =>
                        runtime.DrainAdmission.IsShuttingDown
                        || runtime.ShutdownToken.IsCancellationRequested,
                    cancellationToken
                )
                .ConfigureAwait(false);

        cancellationToken.ThrowIfCancellationRequested();
        // Publication may have been cleared between the Store read and the attempt lookup.
        read = await store.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        if (
            read is ZLinkAuthorityReadResult.Found current
            && ZLinkAuthorityRelocation.FinishingTarget(current.Snapshot) is not null
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The previous relocation still holds the Actor authority publication."
            );
        return read;
    }

    private ZLinkBackendCanonicalActorJoinRequest CreateCanonicalActorJoinRequest(
        ZLinkBackendActorRef actor,
        ZLinkActorAuthorityPayload sourceAuthority,
        ZLinkAuthoritySnapshot sourceAuthoritySnapshot,
        ZLinkSpotHandleSnapshot target,
        ZLinkMessage request
    )
    {
        var encodedRequest = request.Encode(registration.Codecs);
        return new ZLinkBackendCanonicalActorJoinRequest(
            actor,
            sourceAuthority.NodeGeneration,
            sourceAuthoritySnapshot.AuthorityOwnerGeneration,
            checked((ulong)sourceAuthoritySnapshot.OwnerLeaseGeneration),
            target.SpotKind == ZLinkSpotKind.Entry,
            target.NodeRid,
            target.SpotId,
            checked((ulong)target.Generation),
            target.NodeGeneration,
            target.AuthorityOwnerGeneration,
            target.OwnerLeaseGeneration,
            "ZLinkFrameworkActorJoinRequest",
            encodedRequest.ContentType,
            encodedRequest.Payload.ToArray()
        );
    }

    // internal (not private) so unit tests can exercise the ZLJR
    // outer-vs-inner ReplyContentType split directly, matching
    // DecodeCanonicalApplicationReply/ResolveSourceSpotId below.
    internal static async ValueTask<CanonicalAdmission?> TryRequestCanonicalAdmissionAsync(
        IZLinkBackendCanonicalActorJoin transport,
        ZLinkBackendCanonicalActorJoinRequest request,
        long predictedPayloadBytes,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        using var completion = new ZLinkNativeReplyCompletion<ZLinkBackendActorJoinResult>(
            cancellationToken
        );
        if (
            !transport.RequestCanonicalActorJoin(
                request,
                completion.Complete,
                timeout,
                out var correlation
            )
        )
            return null;

        var (join, replyParts) = await completion.Task.ConfigureAwait(false);
        if (join.Result != RequestResult.Ok)
        {
            ZLinkMessageParts.DisposeAll(replyParts);
            throw ZLinkRequestFailureMapper.CreateCompletionException(
                join.Result,
                join.FailureErrno,
                $"Canonical Actor join for '{request.Actor.ActorId}' to SPOT "
                    + $"'{request.TargetSpotId}'"
            );
        }

        try
        {
            if (
                join.JoinResultCode is not 0 and not 1
                || join.Actor != request.Actor with { NodeRid = request.TargetNodeRid }
                || string.IsNullOrEmpty(join.JoinedSpotId)
                || join.JoinedSpotGeneration == 0
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Canonical actorJoin admission reply tail is malformed."
                );

            if (replyParts.Count > 1)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Canonical actorJoin application reply is malformed."
                );

            ZLinkApplicationPayloadEnvelope? application =
                replyParts.Count == 0 ? null : DecodeCanonicalApplicationReply(join, replyParts);
            var handoffId = ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(
                request.Actor.NodeRid,
                request.Actor.ActorId,
                request.Actor.Generation,
                request.ActorNodeGeneration,
                correlation
            );
            var reply = new ZLinkRemoteActorAdmissionReply(
                join.JoinResultCode == 0,
                application?.ContentType,
                application?.Payload.ToArray() ?? [],
                ReservationToken: handoffId,
                ReservedPayloadBytes: predictedPayloadBytes,
                TargetNodeRid: request.TargetNodeRid.ToBytes().ToArray(),
                TargetNodeGeneration: request.TargetNodeGeneration,
                TargetSpotGeneration: join.JoinedSpotGeneration,
                TargetAuthorityOwnerGeneration: request.ActorAuthorityOwnerGeneration,
                TargetSpotAuthorityOwnerGeneration: request.TargetAuthorityOwnerGeneration,
                ReceiveChunkLimitBytes: join.Flags,
                // The ZLJR saved-work row (command 40) fences this as the
                // fixed outer service-wire profile, not the reply's actual
                // typed content type — see ZLinkRemoteActorAdmissionReply.
                RecoveryReplyContentType: application is null
                    ? null
                    : ServiceWireValidator.CONSTANTS.frameworkMultipartContentType
            );
            return new CanonicalAdmission(reply, handoffId);
        }
        catch (ZLinkFrameworkException)
        {
            throw;
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Canonical actorJoin admission reply could not be decoded.",
                innerException: error
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(replyParts);
        }
    }

    // service-wire-v1 ActorJoin(28): spec 51 fixes the reply framing as
    // multipart wrap + sole raw part. The managed mesh has already unwrapped
    // the framework-multipart reply, so the sole part here is delivered as
    // the application reply verbatim — it is never reinterpreted as another
    // (nested) envelope, matching every other target.
    internal static ZLinkApplicationPayloadEnvelope DecodeCanonicalApplicationReply(
        ZLinkBackendActorJoinResult join,
        IReadOnlyList<Message> replyParts
    )
    {
        if (replyParts.Count > 1)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Canonical actorJoin application reply is malformed."
            );

        if (replyParts.Count == 0)
            return new ZLinkApplicationPayloadEnvelope(
                typeof(ZLinkMessage).Name,
                join.ReplyContentType,
                ReadOnlyMemory<byte>.Empty
            );

        return new ZLinkApplicationPayloadEnvelope(
            typeof(ZLinkMessage).Name,
            join.ReplyContentType,
            replyParts[0].AsReadOnlyMemory()
        );
    }

    internal readonly record struct CanonicalAdmission(
        ZLinkRemoteActorAdmissionReply Reply,
        string HandoffId
    );

    private static bool HasCanonicalActorJoinAuthorityFence(
        ZLinkBackendCanonicalActorJoinRequest request
    ) =>
        request.Actor.Generation != 0
        && request.ActorNodeGeneration != 0
        && request.ActorAuthorityOwnerGeneration != 0
        && request.ActorOwnerLeaseGeneration != 0
        && !request.TargetNodeRid.IsEmpty
        && !string.IsNullOrWhiteSpace(request.TargetSpotId)
        && request.TargetSpotGeneration != 0
        && request.TargetNodeGeneration != 0
        && request.TargetAuthorityOwnerGeneration != 0
        && request.TargetOwnerLeaseGeneration != 0;

    private async ValueTask<ZLinkCapturedActorRelocationState> CaptureRelocationStateAsync(
        ZLinkObjectRelocationRegistration relocation,
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        var payload = await ZLinkActorRelocationRegistry
            .CaptureAsync(services, relocation, actor, cancellationToken)
            .ConfigureAwait(false);
        return new ZLinkCapturedActorRelocationState(
            relocation.PolicyKind == 2
                ? ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType
                : ZLinkRemoteActorJoinPackets.RecreateRelocationContentType,
            payload
        );
    }

    private async ValueTask FinalizeCommittedSourceHandoffAsync(
        ZLinkActorRuntimeState actorState,
        ZLinkBackendActorRef sourceActorRef,
        ZLinkBackendActorRef targetActorRef,
        ZLinkAuthoritySnapshot sourceAuthoritySnapshot,
        CancellationToken cancellationToken
    )
    {
        if (
            ZLinkBoundSessionDispatchScope.TryDefer(
                actorState.ActorId,
                ct =>
                    FinalizeCommittedSourceHandoffCoreAsync(
                        actorState,
                        sourceActorRef,
                        targetActorRef,
                        sourceAuthoritySnapshot,
                        ct
                    )
            )
        )
            return;

        await FinalizeCommittedSourceHandoffCoreAsync(
                actorState,
                sourceActorRef,
                targetActorRef,
                sourceAuthoritySnapshot,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask FinalizeCommittedSourceHandoffCoreAsync(
        ZLinkActorRuntimeState actorState,
        ZLinkBackendActorRef sourceActorRef,
        ZLinkBackendActorRef targetActorRef,
        ZLinkAuthoritySnapshot sourceAuthoritySnapshot,
        CancellationToken cancellationToken
    )
    {
        await actorSessionManager
            .FinalizeMigratedSourceAsync(
                actorState,
                sourceActorRef,
                cancellationToken,
                () =>
                    ApplyRemoteActorMigrationCoreAsync(
                        actorState,
                        targetActorRef,
                        sourceAuthoritySnapshot,
                        cancellationToken
                    )
            )
            .ConfigureAwait(false);
    }

    private async ValueTask AbortTargetReservationBestEffortAsync(
        TargetAdmissionReservationRoute reservation,
        CancellationToken stopDeadline
    )
    {
        try
        {
            var header = ZLinkClientCallCodec.CreateEnvelope(
                registration.TimeProvider,
                ZLinkMessageKind.Request,
                reservation.RouterChannelId,
                ZLinkRemoteActorJoinPackets.AdmissionAbortPacketName,
                registration.DefaultRequestTimeout
            );
            var parts = ZLinkRemoteActorJoinPackets.EncodeAdmissionAbortRequest(
                header,
                reservation.ActorId,
                reservation.HandoffId,
                reservation.ReservationToken
            );
            if (stopDeadline.IsCancellationRequested)
            {
                ZLinkMessageParts.DisposeAll(parts);
                return;
            }
            var replyParts = await runtime
                .RequestToSpotViaRouterChannelAsync(
                    reservation.RouterChannelId,
                    reservation.TargetNodeRid,
                    reservation.TargetSpotId,
                    reservation.TargetSpotGeneration,
                    reservation.TargetNodeGeneration,
                    reservation.TargetSpotAuthorityOwnerGeneration,
                    reservation.TargetOwnerLeaseGeneration,
                    parts,
                    registration.DefaultRequestTimeout,
                    stopDeadline
                )
                .ConfigureAwait(false);
            _ =
                ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<ZLinkRemoteActorAdmissionAbortRequest>(
                    replyParts,
                    "Remote actor admission abort reply was empty.",
                    $"Remote actor admission abort failed for '{reservation.ActorId}'.",
                    null
                );
        }
        catch (Exception exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure("actor-target-reservation-abort", exception);
        }
    }

    internal static string ResolveSourceSpotId(ZLinkActorAuthorityPayload sourceAuthority)
    {
        ArgumentNullException.ThrowIfNull(sourceAuthority);
        return ZLinkSpotId.Require(
            sourceAuthority.CurrentSpotId,
            nameof(sourceAuthority.CurrentSpotId)
        );
    }

    private ulong ResolveSessionOwnerNodeGeneration(RoutingId nodeRid)
    {
        foreach (var spotNode in registration.SpotNodes.Values)
        {
            if (spotNode.RoutingId != nodeRid)
                continue;
            var meshName = spotNode.SpotMeshChannelName ?? spotNode.SpotNodeName;
            var generation = runtime
                .GetMeshNodeRuntime(meshName)
                .Node.MeshStatus()
                .LifecycleGeneration;
            if (generation > 0)
                return generation;
        }

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InvalidOperation,
            $"Session owner node '{nodeRid}' lifecycle generation is unavailable."
        );
    }

    private async ValueTask<bool> SealBoundSessionRouteAsync(
        string actorId,
        RoutingId actorNodeRid,
        ZLinkActorBoundSession session,
        ZLinkSessionRelocationContext wireContext,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        CancellationToken cancellationToken
    )
    {
        var sessionOwnerNode = session.SessionNodeRid!.Value;
        var meshName = session.MeshName.Value;
        //  Placed before the local/remote branch: putting it inside one arm
        //  made its absence read as "never reached" when it only meant the
        //  other arm ran.
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"bound_seal_begin actor={actorId} session_node={sessionOwnerNode} local={sessionOwnerNode == runtime.GetMeshNodeRuntime(meshName).Node.RoutingId}"
        );
        var response = await runtime
            .SealSessionRelocationAsync(
                meshName,
                sessionOwnerNode,
                ZLinkSessionRelocationWire.CreateSeal(
                    actorId,
                    actorNodeRid,
                    session,
                    wireContext,
                    targetNodeRid,
                    targetNodeGeneration
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        return response.SealResult == Pb.SessionSealResult.Sealed;
    }

    private async ValueTask AbortBoundSessionRouteSealBestEffortAsync(
        string actorId,
        ZLinkActorRuntimeState actorState,
        string handoffId
    )
    {
        if (
            !actorState.TryGetBoundSession(out var session)
            || session.SessionNodeRid is null
            || session.BindingGeneration == 0
            || session.ObjectGeneration == 0
            || session.AuthorityOwnerGeneration == 0
            || session.SessionOwnerNodeGeneration == 0
        )
            return;
        if (!actorState.TryGetSourceSessionRelocation(handoffId, out var wireContext))
            return;
        try
        {
            await AbortBoundSessionRouteSealAsync(
                    actorId,
                    session,
                    wireContext,
                    CancellationToken.None
                )
                .ConfigureAwait(false);
            actorState.ForgetSourceSessionRelocation(handoffId);
        }
        catch (Exception exception)
        {
            // The session connection or exact binding may already be gone.
            // Its physical cleanup owns the remaining tombstone.
            runtime.ErrorSink.ReportRuntimeTaskException(
                nameof(AbortBoundSessionRouteSealBestEffortAsync),
                exception
            );
        }
    }

    private async ValueTask AbortBoundSessionRouteSealAsync(
        string actorId,
        ZLinkActorBoundSession session,
        ZLinkSessionRelocationContext wireContext,
        CancellationToken cancellationToken
    )
    {
        var sessionOwnerNode = session.SessionNodeRid!.Value;
        var meshName = session.MeshName.Value;
        await runtime
            .RouteSessionRelocationAsync(
                meshName,
                sessionOwnerNode,
                ZLinkSessionRelocationWire.CreateAbort(actorId, session, wireContext),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask ApplyRemoteActorMigrationCoreAsync(
        ZLinkActorRuntimeState actorState,
        ZLinkBackendActorRef targetActorRef,
        ZLinkAuthoritySnapshot sourceAuthoritySnapshot,
        CancellationToken cancellationToken
    )
    {
        actorState.BindNativeActorRef(targetActorRef);
        // Source Context identity remains readable through the source leave
        // callback. Fence new operations now, but retain the exact source
        // activation until FinalizeMigratedSourceAsync retires both together.
        actorState.FenceRuntimeGeneration();
        using var sourceStop = runtime.CreateSourceStopDeadline();
        var stopDeadline = sourceStop.Token;
        using var cleanup = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            stopDeadline
        );
        try
        {
            await actorSessionManager
                .ReleaseActorLocationAfterMoveAsync(
                    actorState,
                    sourceAuthoritySnapshot,
                    cleanup.Token
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopDeadline.IsCancellationRequested)
        {
            // The target authority is confirmed. Finish retiring the local source
            // without submitting further Store cleanup.
        }
    }

    internal static ZLinkFrameworkErrorKind ClassifyPreReadyUnknownFailure(Exception error)
    {
        if (TryClassifyTypedBindingFailure(error, out var bindingKind))
            return bindingKind;
        if (TryClassifyFrameworkFailure(error, out var frameworkKind))
            return frameworkKind;
        return ZLinkFrameworkErrorKind.DeadlineExceeded;
    }

    private static bool TryClassifyTypedBindingFailure(
        Exception error,
        out ZLinkFrameworkErrorKind kind
    )
    {
        for (var current = error; current is not null; current = current.InnerException)
        {
            if (current is ZlinkSubmitException submit)
            {
                kind = submit.Result
                    is ZlinkSubmitException.ErrorCode.NotConnected
                        or ZlinkSubmitException.ErrorCode.NotFound
                    ? ZLinkFrameworkErrorKind.Unavailable
                    : ZLinkFrameworkErrorKind.DeadlineExceeded;
                return true;
            }
            if (current is ZlinkRequestException request)
            {
                kind = request.Result
                    is ZlinkRequestException.ErrorCode.NotConnected
                        or ZlinkRequestException.ErrorCode.NotFound
                    ? ZLinkFrameworkErrorKind.Unavailable
                    : ZLinkFrameworkErrorKind.DeadlineExceeded;
                return true;
            }
            if (current is ZLinkRequestTerminalException terminal)
            {
                kind = terminal.Result is RequestResult.NotConnected or RequestResult.NotFound
                    ? ZLinkFrameworkErrorKind.Unavailable
                    : ZLinkFrameworkErrorKind.DeadlineExceeded;
                return true;
            }
            if (current is AggregateException aggregate)
            {
                var foundTyped = false;
                foreach (var inner in aggregate.InnerExceptions)
                {
                    if (!TryClassifyTypedBindingFailure(inner, out var innerKind))
                        continue;
                    foundTyped = true;
                    if (innerKind == ZLinkFrameworkErrorKind.Unavailable)
                    {
                        kind = ZLinkFrameworkErrorKind.Unavailable;
                        return true;
                    }
                }
                if (foundTyped)
                {
                    kind = ZLinkFrameworkErrorKind.DeadlineExceeded;
                    return true;
                }
            }
        }
        kind = default;
        return false;
    }

    private static bool TryClassifyFrameworkFailure(
        Exception error,
        out ZLinkFrameworkErrorKind kind
    )
    {
        for (var current = error; current is not null; current = current.InnerException)
        {
            if (current is ZLinkFrameworkException framework)
            {
                kind =
                    framework.Kind == ZLinkFrameworkErrorKind.Unavailable
                        ? ZLinkFrameworkErrorKind.Unavailable
                        : ZLinkFrameworkErrorKind.DeadlineExceeded;
                return true;
            }
            if (current is AggregateException aggregate)
            {
                foreach (var inner in aggregate.InnerExceptions)
                {
                    if (
                        TryClassifyFrameworkFailure(inner, out var innerKind)
                        && innerKind == ZLinkFrameworkErrorKind.Unavailable
                    )
                    {
                        kind = ZLinkFrameworkErrorKind.Unavailable;
                        return true;
                    }
                }
            }
        }
        kind = default;
        return false;
    }
}

internal readonly record struct ZLinkCapturedActorRelocationState(
    string ContentType,
    byte[] Payload
);

internal readonly record struct TargetAdmissionReservationRoute(
    string ActorId,
    string HandoffId,
    string ReservationToken,
    RoutingId TargetNodeRid,
    string TargetSpotId,
    ulong TargetSpotGeneration,
    ulong TargetNodeGeneration,
    ulong TargetSpotAuthorityOwnerGeneration,
    ulong TargetOwnerLeaseGeneration,
    string RouterChannelId
);
