using System.Buffers.Binary;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Spots;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Host;

internal sealed partial class ZLinkFrameworkRuntime
{
    private readonly ZLinkActorMessageFollower _actorMessageFollower;

    internal ZLinkActorMessageFollower ActorMessageFollower => _actorMessageFollower;

    internal async ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord> SealSessionRelocationAsync(
        string meshName,
        RoutingId sessionOwnerNode,
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
        CancellationToken cancellationToken
    )
    {
        var node = GetMeshNodeRuntime(meshName).Node;
        if (sessionOwnerNode == node.RoutingId)
        {
            var response = await SealCanonicalSessionActorRouteAsync(seal, cancellationToken)
                .ConfigureAwait(false);
            if (response is { } reply)
                return reply;
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                "The session relocation seal was not acknowledged.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        }
        if (node is not IZLinkBackendSessionRelocationBarrier barrier)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "The MeshNode backend does not provide framework-service-v12 session relocation.",
                ZLinkRetryAdvice.DoNotRetry
            );
        return await barrier
            .SealSessionRelocationAsync(
                sessionOwnerNode,
                seal,
                Registration.DefaultRequestTimeout,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal static void CompleteSessionRelocation(IZLinkBackendSpotNode node, Guid relocationId)
    {
        if (node is IZLinkBackendSessionRelocationBarrier barrier)
            barrier.CompleteSessionRelocation(relocationId);
    }

    internal async ValueTask RouteSessionRelocationAsync(
        string meshName,
        RoutingId sessionOwnerNode,
        ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
        CancellationToken cancellationToken,
        ZLinkSessionRelocationAuthenticatedRoute? acceptedLocalAuthority = null
    )
    {
        var node = GetMeshNodeRuntime(meshName).Node;
        if (sessionOwnerNode == node.RoutingId)
        {
            var senderNodeRid =
                route.Route.Action == ZLinkServiceWireCodec.SessionRelocationRouteAction.Commit
                    ? route.Route.TargetNodeRid
                    : route.Coordinator.NodeRid;
            var senderNodeGeneration =
                route.Route.Action == ZLinkServiceWireCodec.SessionRelocationRouteAction.Commit
                    ? route.Route.TargetNodeGeneration
                    : route.Coordinator.NodeGeneration;
            var expectedAuthorityOwnerGeneration =
                route.Route.Action == ZLinkServiceWireCodec.SessionRelocationRouteAction.Commit
                    ? route.Route.TargetAuthorityOwnerGeneration
                    : route.Route.CurrentAuthorityOwnerGeneration;
            ulong authorityOwnerGeneration;
            ulong ownerLeaseGeneration;
            if (acceptedLocalAuthority is { } accepted)
            {
                if (
                    accepted.NodeRid != senderNodeRid
                    || accepted.NodeGeneration != senderNodeGeneration
                    || !string.Equals(accepted.MeshName, meshName, StringComparison.Ordinal)
                    || accepted.AuthorityOwnerGeneration != expectedAuthorityOwnerGeneration
                    || accepted.OwnerLeaseGeneration == 0
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.InvalidOperation,
                        "The accepted local command 44 proof changed its Actor authority fence.",
                        ZLinkRetryAdvice.DoNotRetry
                    );
                authorityOwnerGeneration = accepted.AuthorityOwnerGeneration;
                ownerLeaseGeneration = accepted.OwnerLeaseGeneration;
            }
            else
            {
                if (
                    senderNodeRid != node.RoutingId
                    || node is not IZLinkBackendLocalActorAuthorityReader authority
                    || !authority.TryGetLocalActorAuthority(
                        new ZLinkBackendActorRef(
                            senderNodeRid,
                            route.Actor.ActorId,
                            route.Actor.ObjectGeneration
                        ),
                        out authorityOwnerGeneration,
                        out ownerLeaseGeneration
                    )
                    || authorityOwnerGeneration != expectedAuthorityOwnerGeneration
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.InvalidOperation,
                        "The local command 44 sender lacks an exact Actor authority fence.",
                        ZLinkRetryAdvice.DoNotRetry
                    );
            }
            _ = RouteCanonicalSessionActor(
                route,
                new ZLinkSessionRelocationAuthenticatedRoute(
                    senderNodeRid,
                    senderNodeGeneration,
                    meshName,
                    authorityOwnerGeneration,
                    ownerLeaseGeneration
                )
            );
            return;
        }
        if (node is not IZLinkBackendSessionRelocationBarrier barrier)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "The MeshNode backend does not provide framework-service-v12 session relocation.",
                ZLinkRetryAdvice.DoNotRetry
            );
        await barrier
            .RouteSessionRelocationAsync(sessionOwnerNode, route, cancellationToken)
            .ConfigureAwait(false);
    }

    internal ValueTask<ZLinkActorJoinResult> JoinActorAsync(
        string spotId,
        IZLinkActor actor,
        ZLinkMessage request,
        CancellationToken cancellationToken = default
    )
    {
        return JoinActorAsync(spotId, actor, request, operationId: null, cancellationToken);
    }

    internal ValueTask<ZLinkActorJoinResult> JoinActorAsync(
        string spotId,
        IZLinkActor actor,
        ZLinkMessage request,
        ZLinkActorJoinOperationId? operationId,
        CancellationToken cancellationToken = default,
        DateTimeOffset? absoluteDeadline = null
    )
    {
        _drainAdmission.RequireSpotAdmission();
        return _actors.JoinActorAsync(
            spotId,
            actor,
            request,
            operationId,
            cancellationToken,
            absoluteDeadline
        );
    }

    internal ValueTask<ZLinkActorJoinResult> JoinActorAsync(
        string spotId,
        ActorRef actor,
        ZLinkMessage request,
        CancellationToken cancellationToken = default
    )
    {
        var managedActor = ResolveOwnedActorRef(actor);
        return JoinActorAsync(spotId, managedActor, request, cancellationToken);
    }

    internal ValueTask<ZLinkActorJoinResult> JoinActorEntrySpotAsync(
        IZLinkActor actor,
        ZLinkMessage request,
        ZLinkActorJoinOperationId? operationId,
        CancellationToken cancellationToken = default,
        DateTimeOffset? absoluteDeadline = null
    )
    {
        _drainAdmission.RequireSpotAdmission();
        return _actors.JoinActorEntrySpotAsync(
            actor,
            request,
            operationId,
            cancellationToken,
            absoluteDeadline
        );
    }

    internal ValueTask<ZLinkActorJoinResult> JoinActorEntrySpotAsync(
        RoutingId spotNodeRid,
        IZLinkActor actor,
        ZLinkMessage request,
        CancellationToken cancellationToken = default
    )
    {
        _drainAdmission.RequireSpotAdmission();
        return _actors.JoinActorEntrySpotAsync(spotNodeRid, actor, request, cancellationToken);
    }

    internal ValueTask<ZLinkActorJoinResult> JoinActorEntrySpotAsync(
        RoutingId spotNodeRid,
        ActorRef actor,
        ZLinkMessage request,
        CancellationToken cancellationToken = default
    )
    {
        var managedActor = ResolveOwnedActorRef(actor);
        return JoinActorEntrySpotAsync(spotNodeRid, managedActor, request, cancellationToken);
    }

    internal ValueTask<ZLinkActorDrainResult> DrainActorsAsync(
        DateTimeOffset absoluteDeadline,
        CancellationToken cancellationToken
    ) =>
        _actorDrainCoordinator.DrainAsync(
            _relocationTargetSelection,
            absoluteDeadline,
            cancellationToken
        );

    internal async ValueTask<ZLinkFrameworkRelocationReason?> PreflightRetireAsync(
        ZLinkFrameworkRelocationMode mode,
        long targetApplicationVersion,
        CancellationToken cancellationToken
    )
    {
        _locationRuntime?.EnsureRelocationAdmissionOpen();
        if (HasUnsupportedManualTopology(Registration))
            return ZLinkFrameworkRelocationReason.ManualTopologyUnsupported;

        var selection = new ZLinkRelocationTargetSelection(mode, targetApplicationVersion);
        _relocationTargetSelection = selection;
        var preflightStage = "initial";
        try
        {
            while (true)
            {
                //  Spec 28: relocation seals new admission while an already
                //  accepted application turn may finish at its Spot boundary.
                //  Waiting for the host-wide operation count here would make an
                //  accepted turn wait for the relocation marker that can only be
                //  published after this preflight returns.
                preflightStage = "relocation_target_preflight";
                if (
                    (
                        Services.GetService<ZLinkSpotRetireTargetRuntime>() is { } spotTarget
                        && await spotTarget
                            .HasFinishingSpotTargetAsync(cancellationToken)
                            .ConfigureAwait(false)
                    )
                    || await _standaloneActorRelocationRuntime
                        .HasFinishingActorTargetAsync(cancellationToken)
                        .ConfigureAwait(false)
                )
                    return ZLinkFrameworkRelocationReason.OperationInProgress;

                preflightStage = "initial_actor_handoff_wait";
                await WaitForAcceptedActorHandoffsAsync(cancellationToken).ConfigureAwait(false);

                var operationBaseline = SnapshotOperationAdmissions();
                var actorBaseline = DrainAdmission.SnapshotActorAdmissions();
                var handoffBaseline = await _actorHandoffAdmissions
                    .SnapshotDrainAsync()
                    .ConfigureAwait(false);
                if (actorBaseline.ActiveCount != 0 || !handoffBaseline.IsSafe)
                    continue;

                var plan = new ZLinkRetirePreflightPlan();
                ZLinkFrameworkRelocationReason? targetBlocker = null;
                preflightStage = "spot_preflight";
                var state = GetOrStartState();
                var spotNodes = AwaitStateLane(
                    state.RunStateAsync(() => state.SpotNodes.Values.ToArray())
                );
                foreach (var node in spotNodes)
                {
                    var blocker = await node
                        .Catalog.PreflightRetireAsync(plan, selection, cancellationToken)
                        .ConfigureAwait(false);
                    if (blocker is not null)
                    {
                        targetBlocker = blocker;
                        break;
                    }
                }

                if (targetBlocker is null)
                {
                    preflightStage = "actor_handoff_wait";
                    await WaitForAcceptedActorHandoffsAsync(cancellationToken)
                        .ConfigureAwait(false);
                    preflightStage = "actor_preflight";
                    targetBlocker = await _actorDrainCoordinator
                        .PreflightAsync(plan, selection, cancellationToken)
                        .ConfigureAwait(false);
                }

                if (targetBlocker is null)
                {
                    preflightStage = "relocation_fence";
                    var fence = await TryBeginRelocationAdmissionFenceAsync(
                            operationBaseline,
                            actorBaseline,
                            handoffBaseline,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (fence is not null)
                        return null;
                    continue;
                }
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"relocation_preflight_blocker mode={mode} target_version={targetApplicationVersion} reason={targetBlocker}"
                );
                if (targetBlocker != ZLinkFrameworkRelocationReason.TargetUnavailable)
                    return targetBlocker;
                preflightStage = "target_wait";
                if (!HasExactAutomaticRouteMeshPeerReadiness())
                {
                    if (
                        await WaitForTargetAvailabilityAsync(
                                Registration.Locations.Options.PollingInterval,
                                cancellationToken
                            )
                            .ConfigureAwait(false) is
                        { } unavailable
                    )
                        return unavailable;
                    continue;
                }

                if (
                    await WaitForTargetAvailabilityAsync(
                            Registration.Locations.Options.PollingInterval,
                            cancellationToken
                        )
                        .ConfigureAwait(false) is
                    { } unavailableAfterReadiness
                )
                    return unavailableAfterReadiness;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"relocation_preflight_cancelled mode={mode} target_version={targetApplicationVersion} stage={preflightStage}"
            );
            throw;
        }
    }

    // A target lookup already established TargetUnavailable before this wait.
    // Preserve that typed blocker when the target-wait deadline expires; the
    // maintenance owner still replaces it with ShutdownRequested when shutdown
    // cancelled the shared relocation operation.
    internal static async ValueTask<ZLinkFrameworkRelocationReason?> WaitForTargetAvailabilityAsync(
        TimeSpan pollingInterval,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await Task.Delay(pollingInterval, cancellationToken).ConfigureAwait(false);
            return null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return ZLinkFrameworkRelocationReason.TargetUnavailable;
        }
    }

    internal async ValueTask<bool> PublishRetiringAsync(CancellationToken cancellationToken)
    {
        var fence = CaptureRelocationAdmissionFence();
        try
        {
            var published =
                _autoConnect is null
                || await _autoConnect.MarkRetiringAsync(cancellationToken).ConfigureAwait(false);
            if (published)
                _drainAdmission.BeginDrain(ZLinkDrainOwner.Relocation);
            else if (fence is { } expectedFence)
                TryReopenRetireAdmissionsAfterRollback(expectedFence);
            return published;
        }
        catch (ZLinkRetiringPublicationRollbackException)
        {
            _drainAdmission.BeginDrain(ZLinkDrainOwner.Relocation);
            _drainAdmission.Seal();
            throw;
        }
        catch
        {
            if (fence is { } expectedFence)
                TryReopenRetireAdmissionsAfterRollback(expectedFence);
            throw;
        }
    }

    internal static bool HasUnsupportedManualTopology(ZLinkFrameworkRegistration registration)
    {
        if (
            registration.SpotNodes.Values.Any(static node =>
                node.Router?.AcquisitionMode == ZLinkPeerAcquisitionMode.Manual
            )
        )
            return true;

        if (
            registration.Channels.Values.Any(static channel =>
                channel.Client?.AcquisitionMode == ZLinkPeerAcquisitionMode.Manual
                || channel.Subscriber?.AcquisitionMode == ZLinkPeerAcquisitionMode.Manual
            )
        )
            return true;

        return registration.Channels.Values.Any(channel =>
            channel.Publisher is not null && !registration.Locations.Enabled
        );
    }

    internal bool HasExactAutomaticRouteMeshPeerReadiness()
    {
        var localNodeRids = Registration
            .SpotNodes.Values.Select(static node => node.EffectiveRoutingId)
            .ToHashSet();
        foreach (var registration in Registration.SpotNodes.Values)
        {
            if (registration.Router?.AcquisitionMode != ZLinkPeerAcquisitionMode.AutoConnect)
                continue;

            var meshName = registration.SpotMeshChannelName ?? registration.SpotNodeName;
            var descriptors = _topologyQuery?.GetCompleteRouteMeshPeers(meshName);
            if (descriptors is null)
                return false;

            var corePeers = GetMeshNodeRuntime(meshName).Node.MeshPeers();
            if (!HasExactPeerReadiness(descriptors, corePeers, localNodeRids))
                return false;
        }

        return true;
    }

    internal static bool HasExactPeerReadiness(
        IReadOnlyList<ZLinkRouteMeshPeerIdentity> descriptors,
        IReadOnlyList<MeshNodePeer> corePeers,
        IReadOnlySet<RoutingId> localNodeRids
    )
    {
        var eligible = descriptors
            .Where(descriptor =>
                !descriptor.Draining && !localNodeRids.Contains(descriptor.NodeRid)
            )
            .ToArray();
        return eligible.Length > 0
            && eligible.All(descriptor =>
                corePeers.Any(peer =>
                    peer.RoutingId == descriptor.NodeRid
                    && peer.LifecycleGeneration == descriptor.LifecycleGeneration
                    && peer.State == MeshPeerState.Admitted
                )
            );
    }

    internal static string? ResolveActorDrainMeshName(
        ZLinkFrameworkRegistration registration,
        string actorType
    )
    {
        return ZLinkActorDrainCoordinator.ResolveMeshName(registration, actorType);
    }

    private IZLinkActor ResolveOwnedActorRef(ActorRef actor)
    {
        if (
            !TryGetCreatedActorState(actor.ActorId, out var state)
            || state.Actor is not { } managedActor
            || state.NativeActorRef is not { } nativeRef
            || nativeRef.NodeRid != actor.NodeRid
            || nativeRef.Generation != actor.ObjectGeneration
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor ref '{actor.ActorId}' is not owned by this runtime."
            );

        return managedActor;
    }

    internal ValueTask DestroyActorAsync(
        RoutingId entrySpotNodeRid,
        IZLinkActor actor,
        CancellationToken cancellationToken = default
    )
    {
        return _actorSessionManager.DestroyActorAsync(
            entrySpotNodeRid,
            actor,
            cancellationToken,
            publishClosing: true
        );
    }

    internal async ValueTask<ZLinkRemoteActorJoinReply> JoinRoutedActorAsync(
        string spotId,
        ZLinkRemoteActorJoinRequest request,
        CancellationToken cancellationToken = default
    )
    {
        _locationRuntime?.EnsureRelocationAdmissionOpen();
        var authorityStore = Registration.Locations.ResolveStore();
        var target = ResolveActorHandoffTarget(spotId);
        var stableType = await ResolveRoutedActorJoinStableTypeAsync(
                request,
                authorityStore,
                type =>
                    ZLinkActorRelocationRegistry.TryResolve(
                        Registration,
                        type,
                        target.NodeRid,
                        out _
                    ),
                cancellationToken
            )
            .ConfigureAwait(false);
        var resolvedAuthorityStore = authorityStore!;
        var relocationStore =
            Registration.Locations.ResolveRelocationStore()
            ?? throw new ZLinkConfigurationException(
                "Cross-node Actor relocation requires a Relocation Store."
            );
        await ValidateActorRelocationTargetAsync(
                request,
                target,
                resolvedAuthorityStore,
                cancellationToken
            )
            .ConfigureAwait(false);
        // A duplicate commit may arrive after the completed handoff has
        // released its durable relocation tree. Its recorded terminal is the
        // authoritative response; do not require the retired tree to remain
        // readable just to answer the same request again.
        if (
            await _actorHandoffAdmissions
                .TryGetJoinOutcomeAsync(request, spotId)
                .ConfigureAwait(false) is
            { } terminalReply
        )
            return terminalReply;
        ZLinkRelocationEnvelope durableEnvelope;
        try
        {
            durableEnvelope = await new ZLinkRelocationPublicationCoordinator(
                ErrorSink,
                resolvedAuthorityStore,
                relocationStore
            )
                .ReadPreparedAsync(ZLinkActorRelocationRoot.Reference(request), cancellationToken)
                .ConfigureAwait(false);
        }
        catch (ZLinkRelocationDataLostException error)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                error.Message,
                retryAdvice: ZLinkRetryAdvice.DoNotRetry,
                error
            );
        }
        var durable = ZLinkActorRelocationRoot.Load(request, durableEnvelope);
        var currentAuthority = await resolvedAuthorityStore
            .ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(request.ActorId),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (
            currentAuthority is ZLinkAuthorityReadResult.Found current
            && ZLinkRelocationAuthorityPayloadCodec.TryDecode(
                current.Snapshot.Payload.Span,
                out var currentPublication
            )
            && (
                !string.Equals(
                    currentPublication.Reference,
                    request.RelocationReference,
                    StringComparison.Ordinal
                )
                || currentPublication.ChecksumCrc32c != request.RelocationChecksumCrc32c
            )
        )
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"handoff_root_mismatch actor={request.ActorId} handoff={request.HandoffId} request_ref={request.RelocationReference} request_crc={request.RelocationChecksumCrc32c} current_ref={currentPublication.Reference} current_crc={currentPublication.ChecksumCrc32c} current_owner={current.Snapshot.OwnerId} current_store={current.Snapshot.StoreVersion}"
            );
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                $"Actor '{request.ActorId}' authority references another relocation root.",
                retryAdvice: ZLinkRetryAdvice.DoNotRetry
            );
        }
        request = ZLinkActorRelocationRoot.WithDurableFrames(request, durable);
        var actorState = GetOrCreateActorState(request.ActorId);
        if (actorState.Handoff.IsQuarantined(request.HandoffId))
        {
            await _actorSessionManager
                .RollbackTransferredActorAsync(request.ActorId, CancellationToken.None)
                .ConfigureAwait(false);
            throw new ZLinkActorHandoffRejectedException(
                $"Actor '{request.ActorId}' handoff failed and its quarantined rollback was reconciled."
            );
        }

        ZLinkActorRelocationRegistry.TryResolve(
            Registration,
            stableType,
            target.NodeRid,
            out var relocation
        );
        if (relocation is null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                $"Actor Authority stable type '{stableType}' is not registered on the target node."
            );
        var ownsImport = false;
        var createdTransferredActor = false;
        var authorityCommitted = actorState.Handoff.IsAuthorityCommitted(request.HandoffId);
        // A hosting handoff's Restore holds one activation admission on the target MeshNode
        // until its authority commit or rejection (MeshNode §5.1).
        Spots.ZLinkActivationConcurrencyAdmission.Lease? admission = null;
        try
        {
            if (!actorState.Handoff.IsKnown(request.HandoffId))
                await _actorHandoffAdmissions
                    .BeginCommitAsync(request, spotId)
                    .ConfigureAwait(false);
            var import = await actorState
                .ExecuteHandoffTransitionAsync(
                    () =>
                    {
                        var import = actorState.Handoff.Import(request);
                        return (Owned: import.OwnsImport, import.Preparation);
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (!import.Owned)
            {
                // A duplicate admission request only observes the
                // already published preparation. Target lifecycle work
                // belongs to the separate completion request.
                return await import.Preparation.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            ownsImport = true;
            admission = GetActorSpotNodeRuntime(stableType)
                ?.ActivationAdmission.Acquire($"ACTOR '{request.ActorId}' handoff");

            await _actorSessionManager
                .PrepareForTransferredActivationAsync(actorState, cancellationToken)
                .ConfigureAwait(false);
            // Hosting handoff: the source node still owns the location row, so
            // the local claim may fence it out with Takeover. This path does not
            // call the Entry Spot create callback; transfer materialization is
            // not a new application-level actor creation.
            var creation = await _actorSessionManager
                .RelocateAndBindActorAsync(
                    request.ActorId,
                    stableType,
                    relocation,
                    ZLinkActorRelocationRegistry.ValidateIncomingPayload(
                        relocation,
                        stableType,
                        request.RelocationContentType,
                        durable.Participant.ApplicationState
                    ),
                    request.ActorGeneration,
                    request.ActorAuthorityOwnerGeneration,
                    ZLinkActorClaimMode.StagedRelocation,
                    publishActorRef: false,
                    cancellationToken
                )
                .ConfigureAwait(false);
            createdTransferredActor = creation.Created;
            var actorId = request.ActorId;
            var actorRef =
                actorState.NativeActorRef
                ?? throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NotFound,
                    $"Actor '{actorId}' does not have a native Actor ref."
                );
            if (actorRef.Generation != request.ActorGeneration)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Actor '{actorId}' target generation changed during handoff."
                );
            var boundRoute = ZLinkRemoteActorJoinPackets.DecodeBoundSessionRoute(request);
            if (boundRoute.HasRouteCoordinates && !boundRoute.IsBound)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    $"Actor '{actorId}' relocation session route has incomplete fencing identity."
                );
            actorState.StageRelocationSessionRoute(
                request.HandoffId,
                boundRoute,
                boundRoute.IsBound
                    ? ZLinkRemoteActorJoinPackets.DecodeSessionRelocationContext(request)
                    : default
            );
            await PrepareTransferredActorTargetAsync(
                    target,
                    creation.Actor,
                    actorState,
                    cancellationToken
                )
                .ConfigureAwait(false);
            // The authority CAS is the visibility boundary. The target
            // lifecycle callback is retryable post-commit work and cannot
            // turn the move back into a source-side rejection.
            var committedAuthority = await PublishTransferredActorAuthorityAsync(
                    actorState,
                    target,
                    request.HandoffId,
                    request.ActorGeneration,
                    ZLinkActorRelocationRoot.Reference(request),
                    durableEnvelope,
                    request.TargetAttemptGeneration,
                    request.TargetAuthorityOwnerGeneration,
                    cancellationToken
                )
                .ConfigureAwait(false);
            actorState.MarkRelocationSessionAuthorityCommitted(
                request.HandoffId,
                actorRef,
                committedAuthority.AuthorityOwnerGeneration,
                committedAuthority.MeshName,
                committedAuthority.NodeGeneration,
                committedAuthority.OwnerLeaseGeneration
            );
            authorityCommitted = true;
            admission?.Release();
            var reply = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, actorRef);
            var recovery = durable.Recovery;
            var completionRequest = new ZLinkRemoteActorHandoffCompletionRequest(
                request.ActorId,
                request.HandoffId,
                request.SourceSpotId,
                request.SourceNodeRid,
                spotId,
                [],
                recovery.OperationIdHigh,
                recovery.OperationIdLow,
                recovery.ReplyContentType,
                recovery.Reply,
                request.BoundSessionNodeRid,
                request.BoundSessionRid,
                request.BoundSessionBindingToken,
                request.BoundSessionBindingGeneration,
                request.BoundSessionObjectGeneration,
                request.BoundSessionAuthorityOwnerGeneration,
                request.BoundSessionMeshName,
                request.BoundSessionTargetNodeGeneration,
                request.BoundSessionOwnerLeaseGeneration,
                request.BoundSessionOwnerNodeGeneration,
                request.BoundSessionAcceptedHighWater,
                request.BoundSessionSessionOwnerId,
                request.BoundSessionSessionOwnerLeaseGeneration
            );
            try
            {
                await CompleteTransferredActorTargetLifecycleAsync(
                        target,
                        actorState,
                        request.HandoffId,
                        reply,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception lifecycleFailure)
            {
                await CompleteFailedCommittedActorHandoffAsync(
                        actorState,
                        request,
                        spotId,
                        reply,
                        completionRequest,
                        lifecycleFailure,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                return reply;
            }
            await _actorHandoffAdmissions
                .RecordJoinOutcomeAsync(request, spotId, reply, Registration.DefaultRequestTimeout)
                .ConfigureAwait(false);
            return reply;
        }
        catch (Exception commitFailure)
        {
            admission?.Release();
            if (authorityCommitted || actorState.Handoff.IsAuthorityCommitted(request.HandoffId))
                throw;

            //  The reply carries only "rejected", so without this the commit
            //  failure that caused it never reaches any log.
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"handoff_commit_failed actor={request.ActorId} spot={spotId} {commitFailure}"
            );
            var rejected = CreateRejectedHandoffReply(request.ActorId);
            await _actorHandoffAdmissions
                .RejectPreparedJoinOutcomeAsync(request, spotId, rejected)
                .ConfigureAwait(false);
            if (ownsImport)
                actorState.Handoff.RejectPreparation(request.HandoffId, rejected);
            actorState.AbortRelocationSessionRoute(request.HandoffId);
            try
            {
                if (!ownsImport)
                {
                    // A conflicting transaction owns the actor handoff state.
                }
                else if (createdTransferredActor)
                {
                    actorState.Handoff.Quarantine(request.HandoffId);
                    await RollbackPreparedTransferredActorAsync(actorState, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                else
                {
                    actorState.Handoff.AbortImport(request.HandoffId);
                }
            }
            catch (Exception rollbackFailure)
            {
                actorState.Handoff.Quarantine(request.HandoffId);
                throw new AggregateException(commitFailure, rollbackFailure);
            }
            finally
            {
                await _actorHandoffAdmissions
                    .AbortAsync(request.HandoffId, CancellationToken.None)
                    .ConfigureAwait(false);
            }

            throw new ZLinkActorHandoffRejectedException(
                $"Actor '{request.ActorId}' handoff commit was rejected.",
                commitFailure
            );
        }
    }

    internal ValueTask<Func<ValueTask>?> ClaimCanonicalRoutedActorJoinRestoreAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        Func<TimeProvider, TimeSpan> captureArrival
    ) =>
        _actorHandoffAdmissions.ReceiveRestoreAsync(
            prepare,
            ReleaseActorJoinPrewarm,
            captureArrival
        );

    internal ValueTask ValidateCanonicalRoutedActorJoinRestoreAsync(
        string spotId,
        ZLinkRemoteActorJoinRequest request,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    ) => _actorHandoffAdmissions.ValidateRestoreAsync(request, spotId, prepare);

    internal async ValueTask PrepareCanonicalRoutedActorJoinTargetAsync(
        string spotId,
        ZLinkActorRuntimeState actorState,
        ZLinkRemoteActorJoinRequest request,
        bool hadPreparedAuthority,
        CancellationToken cancellationToken
    )
    {
        var target = ResolveActorHandoffTarget(spotId);
        var import = actorState.Handoff.Import(request);
        if (!import.OwnsImport)
        {
            _ = await import.Preparation.WaitAsync(cancellationToken).ConfigureAwait(false);
            return;
        }
        //  Spec 15 §4.2: install the real per-actor import and migrate
        //  every arrival parked since Accepted into it, atomically with
        //  removing the prewarm attempt — only the party that owns this
        //  Import call performs the one-time migration. A newer exact
        //  identity may have already evicted this attempt (late PREPARE
        //  for a dead identity) — abort the just-owned import instead of
        //  continuing into lifecycle/CAS work with a stale stage.
        if (
            !hadPreparedAuthority
            && !CompleteActorJoinPrewarmMigration(request.HandoffId, actorState)
        )
        {
            actorState.Handoff.AbortImport(request.HandoffId);
            throw new ZLinkFrameworkException(
                // A superseded PREPARE is a transient ownership race, not an
                // absent Actor. The canonical terminal mapper turns this into
                // actorLocationStale(21), whose public classification is
                // Unavailable.
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{request.ActorId}' relocation admission was superseded "
                    + "by a newer identity before PREPARE."
            );
        }
        var actor =
            actorState.Actor
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{request.ActorId}' has no staged transferred instance."
            );
        await PrepareTransferredActorTargetAsync(target, actor, actorState, cancellationToken)
            .ConfigureAwait(false);
    }

    internal async ValueTask<bool> CompleteCanonicalRoutedActorJoinLifecycleAsync(
        string spotId,
        ZLinkActorRuntimeState actorState,
        ZLinkRemoteActorJoinRequest request,
        ZLinkActorRelocationRecoveryRecord recovery,
        ServiceWireCodec.SpotMembership? previousMembership,
        ulong committedAuthorityOwnerGeneration,
        CancellationToken cancellationToken
    )
    {
        var target = ResolveActorHandoffTarget(spotId);
        var actorRef =
            actorState.NativeActorRef
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{request.ActorId}' has no staged transferred reference."
            );
        var reply = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, actorRef);
        var completion = CreateCanonicalRoutedActorCompletion(request, spotId, recovery);
        try
        {
            await CompleteTransferredActorTargetLifecycleAsync(
                    target,
                    actorState,
                    request.HandoffId,
                    reply,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception lifecycleFailure)
        {
            await CompleteFailedCommittedActorHandoffAsync(
                    actorState,
                    request,
                    spotId,
                    reply,
                    completion,
                    lifecycleFailure,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return false;
        }
        await SubmitCanonicalSourceMembershipLeaveAsync(
                actorRef.NodeRid,
                request,
                previousMembership,
                committedAuthorityOwnerGeneration,
                cancellationToken
            )
            .ConfigureAwait(false);
        await _actorHandoffAdmissions
            .RecordJoinOutcomeAsync(request, spotId, reply, Registration.DefaultRequestTimeout)
            .ConfigureAwait(false);
        return true;
    }

    internal async ValueTask SubmitCanonicalSourceMembershipLeaveAsync(
        RoutingId targetNodeRid,
        ZLinkRemoteActorJoinRequest request,
        ServiceWireCodec.SpotMembership? previousMembership,
        ulong committedAuthorityOwnerGeneration,
        CancellationToken cancellationToken
    )
    {
        try
        {
            if (
                previousMembership is not { } membership
                || GetSpotNodeRuntime(targetNodeRid).Node
                    is not IZLinkBackendCanonicalRelocation transport
            )
                throw new InvalidOperationException(
                    "Actor Join source membership transport is unavailable."
                );
            await transport
                .SendCanonicalActorLeftAsync(
                    RoutingId.From(request.SourceNodeRid),
                    new ServiceWireCodec.ActorLeft29(
                        0,
                        new(new(request.ActorId), new(request.ActorGeneration)),
                        membership,
                        new(committedAuthorityOwnerGeneration)
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            ErrorSink.ReportRuntimeTaskException(
                $"actor-source-leave:{request.ActorId}:{request.HandoffId}",
                failure
            );
        }
    }

    // Direct relocation consumes the canonical cutover payload at the target.
    // Accepted request results are published separately after their handlers run.
    internal async ValueTask CompleteDirectCanonicalRoutedActorJoinAsync(
        string spotId,
        ZLinkActorRuntimeState actorState,
        ZLinkRemoteActorJoinRequest request,
        ZLinkActorRelocationRecoveryRecord recovery,
        string targetMeshName,
        Func<Task> admitPrefix,
        Func<ValueTask> releasePublication,
        CancellationToken cancellationToken,
        Action dispatchOpened,
        Action normalizationCompleted
    )
    {
        var completion = CreateCanonicalRoutedActorCompletion(request, spotId, recovery);
        if (
            !await _actorHandoffAdmissions
                .TryBeginCompletionAsync(completion, spotId)
                .ConfigureAwait(false)
        )
            return;

        try
        {
            if (actorState.Handoff.IsTargetDispatchOpen(request.HandoffId))
            {
                await ScheduleNormalizationAndCompletionAsync().ConfigureAwait(false);
                return;
            }

            // A direct remote join always holds a remote-join import
            // (Handoff.Import), never a canonical maintenance import, so this
            // completion path owns the replay drive itself: the durable and
            // relayed frames already sit in the import queue
            // (Import/AppendPreparedImport) and there is no trailing
            // completion batch in the direct protocol.
            //
            // Ordering (spec 15 §4.2 step 7 / spec 52 §4.3): the Actor's public Join
            // completion callback is part of the target lifecycle and runs
            // BEFORE application dispatch becomes runnable — the replay below
            // is what admits saved/relayed/temporary work into handlers, so
            // the completion terminal must precede it, mirroring the
            // store-based recovery path. Callback traffic issued before the
            // session route commit is held by the session seal and released
            // when the route update lands (spec 15 §4.2 step 8).
            _ = ResolveActorHandoffTarget(spotId);
            await ZLinkActorTargetActivation
                .CompleteAsync(
                    static () => ValueTask.CompletedTask,
                    () =>
                    {
                        actorState.Handoff.PrepareImportedReplay([]);
                        _ = admitPrefix();
                        return ValueTask.CompletedTask;
                    },
                    async () =>
                    {
                        if (recovery.OperationIdHigh != 0 || recovery.OperationIdLow != 0)
                        {
                            var actor =
                                actorState.Actor
                                ?? throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.NotFound,
                                    $"Actor '{request.ActorId}' has no transferred instance for Join completion."
                                );
                            var currentRef =
                                actorState.NativeActorRef
                                ?? throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.NotFound,
                                    $"Actor '{request.ActorId}' has no current reference for Join completion."
                                );
                            var reply =
                                recovery.Reply.Length != 0
                                && recovery.ReplyContentType is { } contentType
                                    ? ZLinkMessage.FromCanonicalActorJoinReply(
                                        contentType,
                                        recovery.Reply,
                                        Registration.Codecs
                                    )
                                    : null;
                            await actorState
                                .ExecuteRelocationCompletionAsync(
                                    currentRef.Generation,
                                    token =>
                                        DeliverActorJoinCompletionAsync(
                                            actorState,
                                            actor,
                                            new ZLinkActorJoinCompletion.Accepted(
                                                new ZLinkActorJoinOperationId(
                                                    recovery.OperationIdHigh,
                                                    recovery.OperationIdLow
                                                ),
                                                currentRef.ToNative(targetMeshName),
                                                reply
                                            ),
                                            token
                                        ),
                                    cancellationToken
                                )
                                .ConfigureAwait(false);
                        }
                    },
                    () =>
                        FinishRelocationSessionRouteAsync(
                            actorState,
                            request.HandoffId,
                            cancellationToken
                        ),
                    async () =>
                    {
                        actorState.Handoff.OpenTransferredActorDispatch(request.HandoffId);
                        dispatchOpened();
                        await ScheduleNormalizationAndCompletionAsync().ConfigureAwait(false);
                    }
                )
                .ConfigureAwait(false);

            ValueTask ScheduleNormalizationAndCompletionAsync()
            {
                if (
                    !TryRunDetached(
                        $"actor-relocation-normalize:{request.HandoffId}",
                        async _ =>
                        {
                            try
                            {
                                await releasePublication().ConfigureAwait(false);
                                await _actorHandoffAdmissions
                                    .RecordCompletionAsync(completion, spotId)
                                    .ConfigureAwait(false);
                                await _actorHandoffAdmissions
                                    .CompleteAsync(request.HandoffId)
                                    .ConfigureAwait(false);
                                actorState.Handoff.Complete(request.HandoffId);
                                normalizationCompleted();
                            }
                            catch
                            {
                                await _actorHandoffAdmissions
                                    .CancelCompletionAsync(completion, spotId)
                                    .ConfigureAwait(false);
                                throw;
                            }
                        }
                    )
                )
                    throw new InvalidOperationException(
                        "Actor relocation normalization could not be scheduled."
                    );
                return ValueTask.CompletedTask;
            }
        }
        catch (Exception completionFailure)
        {
            await _actorHandoffAdmissions
                .CancelCompletionAsync(completion, spotId)
                .ConfigureAwait(false);
            ExceptionDispatchInfo.Capture(completionFailure).Throw();
            throw;
        }
    }

    internal async ValueTask AbortCanonicalRoutedActorJoinTargetAsync(
        string spotId,
        ZLinkActorRuntimeState actorState,
        ZLinkRemoteActorJoinRequest request,
        bool createdTransferredActor,
        CancellationToken cancellationToken
    )
    {
        var rejected = CreateRejectedHandoffReply(request.ActorId);
        await _actorHandoffAdmissions
            .RejectPreparedJoinOutcomeAsync(request, spotId, rejected)
            .ConfigureAwait(false);
        actorState.Handoff.RejectPreparation(request.HandoffId, rejected);
        actorState.AbortRelocationSessionRoute(request.HandoffId);
        try
        {
            if (createdTransferredActor)
            {
                actorState.Handoff.Quarantine(request.HandoffId);
                await DiscardStagedRoutedActorJoinAsync(
                        actorState,
                        createdTransferredActor,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            else
            {
                actorState.Handoff.AbortImport(request.HandoffId);
            }
        }
        finally
        {
            ReleaseActorJoinPrewarm(request.HandoffId);
            await _actorHandoffAdmissions
                .AbortAsync(request.HandoffId, CancellationToken.None)
                .ConfigureAwait(false);
        }
    }

    internal async ValueTask RollbackCanonicalRoutedActorJoinPreparationAsync(
        string spotId,
        ZLinkActorRuntimeState actorState,
        ZLinkRemoteActorJoinRequest request,
        bool createdTransferredActor,
        CancellationToken cancellationToken
    )
    {
        await _actorHandoffAdmissions.RollbackCommitAsync(request, spotId).ConfigureAwait(false);
        actorState.AbortRelocationSessionRoute(request.HandoffId);
        actorState.Handoff.AbortImport(request.HandoffId);
        await DiscardStagedRoutedActorJoinAsync(
                actorState,
                createdTransferredActor,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask DiscardStagedRoutedActorJoinAsync(
        ZLinkActorRuntimeState actorState,
        bool createdTransferredActor,
        CancellationToken cancellationToken
    )
    {
        // Restore only staged the target's local membership. The source
        // still owns the authority and no target Join callback has run.
        if (actorState.LiveActivation is { } activation && actorState.Actor is { } actor)
            activation.DetachRelocatedPerActorMember(actor, actorState);
        if (createdTransferredActor)
            await _actorSessionManager
                .RollbackTransferredActorAsync(actorState.ActorId, cancellationToken)
                .ConfigureAwait(false);
    }

    internal static ZLinkRemoteActorHandoffCompletionRequest CreateCanonicalRoutedActorCompletion(
        ZLinkRemoteActorJoinRequest request,
        string spotId,
        ZLinkActorRelocationRecoveryRecord recovery
    ) =>
        new(
            request.ActorId,
            request.HandoffId,
            request.SourceSpotId,
            request.SourceNodeRid,
            spotId,
            [],
            recovery.OperationIdHigh,
            recovery.OperationIdLow,
            recovery.ReplyContentType,
            recovery.Reply,
            request.BoundSessionNodeRid,
            request.BoundSessionRid,
            request.BoundSessionBindingToken,
            request.BoundSessionBindingGeneration,
            request.BoundSessionObjectGeneration,
            request.BoundSessionAuthorityOwnerGeneration,
            request.BoundSessionMeshName,
            request.BoundSessionTargetNodeGeneration,
            request.BoundSessionOwnerLeaseGeneration,
            request.BoundSessionOwnerNodeGeneration,
            request.BoundSessionAcceptedHighWater,
            request.BoundSessionSessionOwnerId,
            request.BoundSessionSessionOwnerLeaseGeneration
        );

    internal async ValueTask CompleteRoutedActorHandoffAsync(
        string spotId,
        ZLinkRemoteActorHandoffCompletionRequest request,
        CancellationToken cancellationToken
    )
    {
        var authorityStore =
            Registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException(
                "Actor relocation completion requires an Authority Store."
            );
        var relocationStore =
            Registration.Locations.ResolveRelocationStore()
            ?? throw new ZLinkConfigurationException(
                "Actor relocation completion requires a Relocation Store."
            );
        var ownsRecordedCompletion = await _actorHandoffAdmissions
            .TryBeginCompletionAsync(request, spotId)
            .ConfigureAwait(false);
        // Completion state is process-local. A restarted target does not
        // reconstruct the Actor callback or replay frames from a durable
        // completion journal; the object remains unavailable until an
        // explicit application operation recreates it.
        if (!ownsRecordedCompletion)
            return;
        var publishedRead = await authorityStore
            .ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(request.ActorId),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (
            publishedRead is not ZLinkAuthorityReadResult.Found publishedFound
            || !ZLinkRelocationAuthorityPayloadCodec.TryDecode(
                publishedFound.Snapshot.Payload.Span,
                out var publishedManifest
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                $"Actor '{request.ActorId}' relocation reference is not published.",
                retryAdvice: ZLinkRetryAdvice.DoNotRetry
            );
        var publishedReference = publishedManifest.Reference;
        if (
            !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                publishedManifest.ApplicationPayload.Span,
                out var publishedActorAuthority
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                $"Actor '{request.ActorId}' published authority identity is unreadable.",
                retryAdvice: ZLinkRetryAdvice.DoNotRetry
            );
        var actorState = GetOrCreateActorState(request.ActorId);

        try
        {
            var target = ResolveActorHandoffTarget(spotId);
            var actorRef =
                actorState.NativeActorRef
                ?? throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NotFound,
                    $"Actor '{request.ActorId}' does not have a native Actor ref during route commit."
                );
            var relocationId = Guid.ParseExact(request.HandoffId, "N");
            var actorLocations = RequireActorRelocationLocationLifecycle(
                LocationLifecycle,
                request.ActorId
            ).ActorOwnership;
            if (
                !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                    publishedFound.Snapshot.Payload.Span,
                    out var canonical
                )
                || canonical.RelocationHigh
                    != BinaryPrimitives.ReadUInt64BigEndian(
                        relocationId.ToByteArray(bigEndian: true).AsSpan(0, 8)
                    )
                || canonical.RelocationLow
                    != BinaryPrimitives.ReadUInt64BigEndian(
                        relocationId.ToByteArray(bigEndian: true).AsSpan(8, 8)
                    )
                || !string.Equals(
                    canonical.RelocationReference,
                    publishedReference,
                    StringComparison.Ordinal
                )
                || !IsCompletedCanonicalActorRelocation(publishedFound.Snapshot, publishedReference)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{request.ActorId}' target completion authority is not ready.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            var recoveryBoundRoute = ZLinkRemoteActorJoinPackets.DecodeBoundSessionRoute(request);
            if (
                recoveryBoundRoute.IsBound
                && !actorState.TryGetStagedRelocationSessionRoute(request.HandoffId, out _)
            )
            {
                var committedAuthority = publishedActorAuthority;
                actorState.StageRelocationSessionRoute(
                    request.HandoffId,
                    recoveryBoundRoute,
                    ZLinkRemoteActorJoinPackets.DecodeSessionRelocationContext(request)
                );
                actorState.MarkRelocationSessionAuthorityCommitted(
                    request.HandoffId,
                    actorRef,
                    publishedFound.Snapshot.AuthorityOwnerGeneration,
                    ZLinkMeshName.FromBoundary(
                        committedAuthority.MeshName,
                        nameof(committedAuthority.MeshName)
                    ),
                    committedAuthority.NodeGeneration,
                    committedAuthority.OwnerLeaseGeneration
                );
            }
            try
            {
                var lifecycleReply = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, actorRef);
                await CompleteTransferredActorTargetLifecycleAsync(
                        target,
                        actorState,
                        request.HandoffId,
                        lifecycleReply,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception lifecycleFailure)
            {
                // Authority has already moved. A target lifecycle failure is
                // therefore terminal at the target and must not make the
                // source reopen or roll back its old membership.
                _ = actorState.Handoff.FailJoinedNotification(
                    request.HandoffId,
                    ZLinkRemoteActorJoinPackets.CreateJoinReply(true, actorRef)
                );
                await DeliverFailedTransferredActorJoinAsync(
                        actorState,
                        request,
                        lifecycleFailure,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (ownsRecordedCompletion)
                {
                    await _actorHandoffAdmissions
                        .RecordCompletionAsync(request, spotId)
                        .ConfigureAwait(false);
                    await _actorHandoffAdmissions
                        .CompleteAsync(request.HandoffId)
                        .ConfigureAwait(false);
                }

                return;
            }
            var canonicalMaintenance = actorState.Handoff.IsCanonicalMaintenanceHandoff(
                request.HandoffId
            );
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"handoff_recovery_replay_path actor={request.ActorId} handoff={request.HandoffId} canonical={canonicalMaintenance} frames={request.Frames.Count}"
            );
            ZLinkStandaloneActorRelocationProgress? replayProgress = null;
            ZLinkRelocationEnvelope? replayIdentity = null;
            ZLinkLocationOwnerToken replayOwner = default;
            ZLinkStandaloneActorRelocationProgressCoordinator? replayCoordinator = null;
            var replayFrames = request.Frames.ToArray();
            var hasAcceptedRequests = replayFrames.Any(static frame =>
                frame.RelocationReplyRouteId != 0
            );
            Func<ValueTask> normalizeAuthority = canonicalMaintenance
                ? NormalizeSteadyAsync
                : ReleasePublishedAsync;
            await ZLinkActorTargetActivation
                .CompleteAsync(
                    async () =>
                    {
                        if (canonicalMaintenance)
                        {
                            replayIdentity = await ZLinkRelocationTreeStore
                                .GetAsync(
                                    relocationStore,
                                    publishedReference,
                                    publishedManifest.ChecksumCrc32c,
                                    cancellationToken
                                )
                                .ConfigureAwait(false);
                            replayOwner = RequireStandaloneActorTargetOwner();
                            replayCoordinator = CreateStandaloneActorProgressCoordinator(
                                publishedActorAuthority,
                                canonical.TargetAttemptGeneration,
                                relocationId,
                                replayOwner
                            );
                            replayProgress = await replayCoordinator
                                .ReadAsync(replayIdentity, replayOwner, cancellationToken)
                                .ConfigureAwait(false);
                            replayFrames = ZLinkStandaloneActorRelocationRuntime
                                .DecodeAcceptedRecords(
                                    replayProgress.Root.Participants.Single().AcceptedJobs
                                )
                                .Select(record => record.Frame)
                                .ToArray();
                            hasAcceptedRequests = replayFrames.Any(static frame =>
                                frame.RelocationReplyRouteId != 0
                            );
                        }
                    },
                    () =>
                    {
                        if (canonicalMaintenance)
                        {
                            _ = actorState.Handoff.PrepareCanonicalMaintenanceReplay(
                                request.HandoffId
                            );
                            _ = QueueCanonicalStandaloneActorFrames(
                                actorState,
                                publishedActorAuthority,
                                replayIdentity!,
                                request.HandoffId,
                                replayProgress!.Authority,
                                replayFrames
                            );
                        }
                        else
                        {
                            actorState.Handoff.PrepareImportedReplay(request.Frames);
                            _ = AdmitTransferredActorPrefix(
                                actorState,
                                request.HandoffId,
                                publishedActorAuthority.MeshName
                            );
                        }
                        return ValueTask.CompletedTask;
                    },
                    async () =>
                    {
                        if (request.OperationIdHigh != 0 || request.OperationIdLow != 0)
                        {
                            var actor =
                                actorState.Actor
                                ?? throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.NotFound,
                                    $"Actor '{request.ActorId}' has no transferred instance for Join completion."
                                );
                            var currentRef =
                                actorState.NativeActorRef
                                ?? throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.NotFound,
                                    $"Actor '{request.ActorId}' has no current reference for Join completion."
                                );
                            var reply =
                                request.Reply is { Length: > 0 } payload
                                && request.ReplyContentType is { } contentType
                                    ? ZLinkMessage.FromCanonicalActorJoinReply(
                                        contentType,
                                        payload,
                                        Registration.Codecs
                                    )
                                    : null;
                            await actorState
                                .ExecuteRelocationCompletionAsync(
                                    currentRef.Generation,
                                    token =>
                                        DeliverActorJoinCompletionAsync(
                                            actorState,
                                            actor,
                                            new ZLinkActorJoinCompletion.Accepted(
                                                new ZLinkActorJoinOperationId(
                                                    request.OperationIdHigh,
                                                    request.OperationIdLow
                                                ),
                                                currentRef.ToNative(
                                                    publishedActorAuthority.MeshName
                                                ),
                                                reply
                                            ),
                                            token
                                        ),
                                    cancellationToken
                                )
                                .ConfigureAwait(false);
                        }
                    },
                    () =>
                        FinishRelocationSessionRouteAsync(
                            actorState,
                            request.HandoffId,
                            cancellationToken
                        ),
                    async () =>
                    {
                        actorState.Handoff.OpenTransferredActorDispatch(request.HandoffId);
                        await ScheduleNormalizationAndCompletionAsync().ConfigureAwait(false);
                    }
                )
                .ConfigureAwait(false);

            ValueTask ScheduleNormalizationAndCompletionAsync()
            {
                if (
                    !TryRunDetached(
                        $"routed-actor-relocation-normalize:{request.HandoffId}",
                        async _ =>
                        {
                            try
                            {
                                await normalizeAuthority().ConfigureAwait(false);
                                await _actorHandoffAdmissions
                                    .RecordCompletionAsync(request, spotId)
                                    .ConfigureAwait(false);
                                await _actorHandoffAdmissions
                                    .CompleteAsync(request.HandoffId)
                                    .ConfigureAwait(false);
                                actorState.Handoff.Complete(request.HandoffId);
                            }
                            catch
                            {
                                if (ownsRecordedCompletion)
                                    await _actorHandoffAdmissions
                                        .CancelCompletionAsync(request, spotId)
                                        .ConfigureAwait(false);
                                throw;
                            }
                        }
                    )
                )
                    throw new InvalidOperationException(
                        "Routed Actor relocation normalization could not be scheduled."
                    );
                return ValueTask.CompletedTask;
            }

            ValueTask ReleasePublishedAsync() => ReleasePublishedAsyncCore();

            async ValueTask ReleasePublishedAsyncCore()
            {
                var released = await new ZLinkRelocationPublicationCoordinator(
                    ErrorSink,
                    authorityStore,
                    relocationStore
                )
                    .ReleasePublishedAsync(
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(request.ActorId),
                        publishedReference,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (released is { } releasedSnapshot)
                    await actorLocations
                        .UpdateTrackedSnapshotAsync(request.ActorId, releasedSnapshot)
                        .ConfigureAwait(false);
            }

            async ValueTask NormalizeSteadyAsync()
            {
                var steady = await replayCoordinator!
                    .NormalizeSteadyAsync(replayIdentity!, replayOwner, cancellationToken)
                    .ConfigureAwait(false);
                await actorLocations
                    .UpdateTrackedSnapshotAsync(request.ActorId, steady)
                    .ConfigureAwait(false);
            }
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"handoff_completion actor={request.ActorId} id={request.HandoffId} frames={request.Frames.Count}"
            );
        }
        catch (Exception handoffFailure)
        {
            if (ownsRecordedCompletion)
                await _actorHandoffAdmissions
                    .CancelCompletionAsync(request, spotId)
                    .ConfigureAwait(false);
            ExceptionDispatchInfo.Capture(handoffFailure).Throw();
            throw;
        }
    }

    internal static bool IsCompletedCanonicalActorRelocation(
        ZLinkAuthoritySnapshot snapshot,
        string expectedReference
    ) =>
        ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(snapshot, out var publication)
        && publication.Phase
            is >= (byte)ZLinkStandaloneActorCanonicalPhase.Activated
                and <= (byte)ZLinkStandaloneActorCanonicalPhase.Completed
        && string.Equals(
            publication.RelocationReference,
            expectedReference,
            StringComparison.Ordinal
        )
        && ZLinkActorAuthorityPayloadCodec.TryDecode(
            publication.SteadyAuthorityPayload.Span,
            out _
        );

    //  Relocation의 bound session route는 target 쪽에서만 풀린다. 완료 명령과
    //  reconcile 두 경로가 같은 꼬리를 부르지 않으면, 한쪽이 stage를 먼저
    //  치웠을 때 seal이 영구히 남아 이후 frame이 전부 거절된다.
    internal async ValueTask FinishRelocationTargetAsync(
        ZLinkActorRuntimeState actorState,
        string meshName,
        string handoffId,
        CancellationToken cancellationToken
    )
    {
        //  Staged relocation은 target에서 claim을 건너뛴다(`ZLinkActorClaimMode
        //  .StagedRelocation`). 이동이 끝난 뒤에도 아무도 adopt하지 않으면 target의
        //  location owner가 그 actor를 모르는 채로 남아, 이후 spot join이
        //  `not tracked by this location owner`로 실패한다.
        if (
            LocationLifecycle is { } locations
            && actorState.ActorType is { } actorType
            && actorState.NativeActorRef is { } nativeActor
        )
            await locations
                .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                    actorState.ActorId,
                    actorType,
                    nativeActor.ToNative(meshName),
                    _ => DeactivateActorOnOwnershipLossAsync(actorState),
                    cancellationToken
                )
                .ConfigureAwait(false);
        await FinishRelocationSessionRouteAsync(actorState, handoffId, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask FinishRelocationSessionRouteAsync(
        ZLinkActorRuntimeState actorState,
        string handoffId,
        CancellationToken cancellationToken
    )
    {
        //  이미 다른 경로가 끝냈으면 commit이 null이라 그대로 no-op이다.
        var commit = await CommitSessionRouteAsync(actorState, handoffId, cancellationToken)
            .ConfigureAwait(false);
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"relocation_session_route commit={(commit ? "present" : "none")} actor={actorState.ActorId} handoff={handoffId}"
        );
    }

    private async ValueTask<bool> CommitSessionRouteAsync(
        ZLinkActorRuntimeState actorState,
        string handoffId,
        CancellationToken cancellationToken
    )
    {
        var commit = await CommitCompletedSessionRouteAsync(
                actorState,
                handoffId,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (!commit)
            return false;
        return true;
    }

    private static async ValueTask<Exception?> ObserveSessionRouteCommitTaskAsync(
        Task<bool>? task,
        string operation
    )
    {
        if (task is null)
            return null;
        try
        {
            await task.ConfigureAwait(false);
            return null;
        }
        catch (Exception exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure(operation, exception);
            return exception;
        }
    }

    private async ValueTask<bool> CommitCompletedSessionRouteAsync(
        ZLinkActorRuntimeState actorState,
        string handoffId,
        CancellationToken cancellationToken
    )
    {
        if (!actorState.TryGetCommittedRelocationSessionRoute(handoffId, out var pending))
            return false;

        var route = pending.Route;
        var meshName =
            route.MeshName
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorState.ActorId}' session route has no Mesh."
            );
        var sessionOwnerNode = route.NodeRid!.Value;
        var command44 = actorState.CreateRelocationSessionRoute(handoffId);
        var acceptedTarget =
            pending.TargetActor
            ?? throw new InvalidOperationException(
                "A committed session route requires a target Actor proof."
            );
        var acceptedTargetMesh =
            pending.TargetMeshName
            ?? throw new InvalidOperationException(
                "A committed session route requires a target Mesh proof."
            );
        await RouteSessionRelocationAsync(
                meshName,
                sessionOwnerNode,
                command44,
                cancellationToken,
                new ZLinkSessionRelocationAuthenticatedRoute(
                    acceptedTarget.NodeRid,
                    pending.TargetNodeGeneration,
                    acceptedTargetMesh.Value,
                    pending.TargetAuthorityOwnerGeneration,
                    pending.TargetOwnerLeaseGeneration
                )
            )
            .ConfigureAwait(false);
        actorState.CompleteRelocationSessionRoute(handoffId);
        return true;
    }

    private async ValueTask RollbackPreparedTransferredActorAsync(
        ZLinkActorRuntimeState actorState,
        CancellationToken cancellationToken
    )
    {
        if (actorState.ContextInvalidated)
        {
            await _actorSessionManager
                .DiscardLocationExecutionAsync(actorState)
                .ConfigureAwait(false);
            return;
        }
        if (actorState is { Actor: { } actor, LiveActivation: { } activation })
            activation.AbortStagedRelocatedPerActorMember(actor, actorState);
        await _actorSessionManager
            .RollbackTransferredActorAsync(actorState.ActorId, cancellationToken)
            .ConfigureAwait(false);
    }

    private static ZLinkRemoteActorJoinReply CreateRejectedHandoffReply(string actorId) =>
        ZLinkRemoteActorJoinPackets.CreateJoinReply(
            false,
            new ZLinkBackendActorRef(RoutingId.From("rejected"), actorId, 0)
        );

    private async ValueTask<ZLinkCommittedActorAuthority> PublishTransferredActorAuthorityAsync(
        ZLinkActorRuntimeState actorState,
        ActorHandoffTarget target,
        string handoffId,
        ulong sourceObjectGeneration,
        ZLinkRelocationManifestReference relocationReference,
        ZLinkRelocationEnvelope relocationRoot,
        ulong targetAttemptGeneration,
        ulong targetAuthorityOwnerGeneration,
        CancellationToken cancellationToken
    )
    {
        var locations = RequireActorRelocationLocationLifecycle(
            LocationLifecycle,
            actorState.ActorId
        );

        var actorRef =
            actorState.NativeActorRef
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorState.ActorId}' does not have a native Actor ref during location commit."
            );
        var targetSpotId =
            target.UserSpot?.SpotId
            ?? target.EntrySpot?.SpotId
            ?? throw new InvalidOperationException(
                $"Actor '{actorState.ActorId}' handoff target has no Spot identity."
            );
        var targetSpotGeneration =
            target.UserSpot?.ObjectGeneration ?? target.EntrySpot!.ObjectGeneration;

        var actorType =
            actorState.ActorType
            ?? throw new InvalidOperationException(
                $"Actor '{actorState.ActorId}' has no registered type during handoff."
            );
        var meshName =
            ResolveActorDrainMeshName(Registration, actorType)
            ?? throw new InvalidOperationException(
                $"Actor '{actorState.ActorId}' has no mesh during handoff."
            );
        var committedAuthority = await locations
            .ActorOwnership.CommitTransferredActorAuthorityAsync(
                actorState.ActorId,
                actorRef.ToNative(meshName),
                meshName,
                targetSpotId,
                targetSpotGeneration,
                target.UserSpot is null ? ZLinkSpotKind.Entry : ZLinkSpotKind.User,
                Guid.ParseExact(handoffId, "N"),
                actorState.TryGetStagedRelocationSessionRoute(handoffId, out var stagedSessionRoute)
                    ? stagedSessionRoute
                    : default,
                relocationReference,
                relocationRoot,
                targetAttemptGeneration,
                targetAuthorityOwnerGeneration,
                _ => DeactivateActorOnOwnershipLossAsync(actorState),
                cancellationToken
            )
            .ConfigureAwait(false);
        actorState.Handoff.MarkAuthorityCommitted(
            handoffId,
            sourceObjectGeneration,
            actorRef.Generation
        );
        GetMeshNodeRuntime(meshName)
            .Node.SetLocalActorAuthority(actorRef, committedAuthority.AuthorityOwnerGeneration);
        LogActorHandoff($"location_committed actor={actorState.ActorId} spot={target.TargetRid}");
        return committedAuthority;
    }

    internal static ZLinkLocationLifecycle RequireActorRelocationLocationLifecycle(
        ZLinkLocationLifecycle? lifecycle,
        string actorId
    ) =>
        lifecycle
        ?? throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotFound,
            $"Actor '{actorId}' relocation cannot publish authority because the Location runtime is unavailable."
        );

    internal async ValueTask<ZLinkRemoteActorAdmissionReply> AdmitCanonicalActorJoinAsync(
        string spotId,
        ActorJoinRequest request,
        ZLinkApplicationPayloadEnvelope? payload,
        CancellationToken cancellationToken = default
    )
    {
        var application =
            payload
            ?? new ZLinkApplicationPayloadEnvelope(
                typeof(ZLinkMessage).Name,
                ZLinkEnvelopeCodec.DefaultContentType,
                ReadOnlyMemory<byte>.Empty
            );
        var authorityStore =
            Registration.Locations.ResolveStore()
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Canonical actorJoin requires an available Authority Store."
            );
        var sourceAuthorityRead = await authorityStore
            .ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(request.Actor.ActorId),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (
            sourceAuthorityRead is not ZLinkAuthorityReadResult.Found source
            || source.Snapshot.ObjectGeneration != request.Actor.ObjectGeneration
            || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                source.Snapshot.Payload.Span,
                out var sourceAuthority
            )
            || sourceAuthority.NodeRid != request.Actor.NodeRid
            || sourceAuthority.NodeGeneration != request.ActorNodeGeneration
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Canonical actorJoin source authority for '{request.Actor.ActorId}' changed before admission."
            );
        var sourceSpotId = ZLinkActorRemoteJoiner.ResolveSourceSpotId(sourceAuthority);
        var stableType = await ResolveCanonicalActorJoinStableTypeAsync(
                request,
                authorityStore,
                type =>
                    ZLinkActorRelocationRegistry.TryResolve(
                        Registration,
                        type,
                        request.TargetNodeRid,
                        out _
                    ),
                cancellationToken
            )
            .ConfigureAwait(false);
        ZLinkActorRelocationRegistry.TryResolve(
            Registration,
            stableType,
            request.TargetNodeRid,
            out var relocation
        );
        if (relocation is null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                $"Actor type '{stableType}' relocation policy is not registered on the target node."
            );
        using var applicationMessage = Message.From(application.Payload);
        var reservationPayload = ZLinkMessage.FromEnvelopePayload(
            application.ContentType,
            applicationMessage,
            Registration.Codecs
        );
        var predictedPayloadBytes =
            ZLinkRemoteActorJoinPackets.MeasurePredictedRelocationPayloadBytes(
                reservationPayload,
                Registration.Codecs,
                relocation.PolicyKind == 2
            );
        var handoffId = ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(
            request.Actor.NodeRid,
            request.Actor.ActorId,
            request.Actor.ObjectGeneration,
            request.ActorNodeGeneration,
            request.Correlation
        );
        // The canonical request has no private handoff identifier or type.
        // This deterministic local reservation key is only the existing
        // admission/prewarm bookkeeping identity; stable type and every
        // route fence stay Store-owned in AdmitRoutedActorJoinAsync.
        var admission = new ZLinkRemoteActorAdmissionRequest(
            request.Actor.ActorId,
            stableType,
            sourceSpotId,
            request.Actor.NodeRid.ToBytes().ToArray(),
            application.ContentType,
            application.Payload.ToArray(),
            handoffId,
            ActorGeneration: request.Actor.ObjectGeneration,
            ActorAuthorityOwnerGeneration: request.ActorAuthorityOwnerGeneration,
            PredictedPayloadBytes: predictedPayloadBytes,
            TargetSpotGeneration: request.TargetSpotGeneration,
            TargetSpotAuthorityOwnerGeneration: request.TargetAuthorityOwnerGeneration,
            Canonical: new ZLinkCanonicalActorJoinAdmission(request)
        );
        return await AdmitRoutedActorJoinAsync(spotId, admission, cancellationToken)
            .ConfigureAwait(false);
    }

    internal async ValueTask<ZLinkRemoteActorAdmissionReply> AdmitRoutedActorJoinAsync(
        string spotId,
        ZLinkRemoteActorAdmissionRequest request,
        CancellationToken cancellationToken = default
    )
    {
        //  Entry point for the target side of a relocation. Without this a
        //  stall between arrival and the admission decision is invisible.
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"admit_entry actor={request.ActorId} spot={spotId} draining={_drainAdmission.IsDraining}"
        );
        if (!_drainAdmission.TryEnterActorAdmission(out var admissionLease))
            return ZLinkRemoteActorJoinPackets.CreateAdmissionReply(
                false,
                ZLinkMessage.Empty,
                Registration.Codecs,
                request.DeadlineUnixTimeMilliseconds
            );
        using (admissionLease)
        {
            var target = ResolveActorHandoffTarget(spotId);

            return await _actorHandoffAdmissions
                .AdmitAsync(
                    request,
                    spotId,
                    async ct =>
                    {
                        var targetSpotGeneration =
                            target.UserSpot?.ObjectGeneration
                            ?? target.EntrySpot?.ObjectGeneration
                            ?? 0;
                        var targetNodeGeneration = GetSpotNodeRuntime(target.NodeRid)
                            .Node.MeshStatus()
                            .LifecycleGeneration;
                        var canonical = request.Canonical;
                        var authorityStore = Registration.Locations.ResolveStore();
                        if (authorityStore is null)
                        {
                            if (canonical is not null)
                                throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.Unavailable,
                                    "Canonical actorJoin requires an available Authority Store."
                                );
                            throw new ZLinkConfigurationException(
                                "Cross-node Actor relocation requires an Authority Store."
                            );
                        }
                        var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(
                            request.ActorId
                        );
                        ZLinkAuthorityReadResult authorityRead;
                        try
                        {
                            authorityRead = await authorityStore
                                .ReadAuthorityAsync(authorityKey, ct)
                                .ConfigureAwait(false);
                        }
                        catch (Exception error)
                            when (canonical is not null && error is not OperationCanceledException)
                        {
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.Unavailable,
                                $"Canonical actorJoin could not read Actor '{request.ActorId}' Authority.",
                                innerException: error
                            );
                        }
                        if (
                            canonical is not null
                            && authorityRead is ZLinkAuthorityReadResult.Missing
                        )
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.NotFound,
                                $"Actor '{request.ActorId}' Authority row was not found."
                            );
                        var canonicalActorFenceValid =
                            canonical is null
                            || (
                                canonical.Request.Actor.ObjectGeneration != 0
                                && canonical.Request.ActorNodeGeneration != 0
                                && canonical.Request.ActorAuthorityOwnerGeneration != 0
                                && canonical.Request.ActorOwnerLeaseGeneration != 0
                                && authorityRead
                                    is ZLinkAuthorityReadResult.Found canonicalAuthority
                                && canonicalAuthority.Snapshot.Allocation.Descriptor.Rid
                                    == canonical.Request.Actor.NodeRid
                                && canonicalAuthority
                                    .Snapshot
                                    .Allocation
                                    .DescriptorLifecycleGeneration
                                    == canonical.Request.ActorNodeGeneration
                                && canonicalAuthority.Snapshot.Allocation.State
                                    == ZLinkPlacementAllocationState.Active
                                && canonicalAuthority.Snapshot.OwnerLeaseGeneration > 0
                                && (ulong)canonicalAuthority.Snapshot.OwnerLeaseGeneration
                                    == canonical.Request.ActorOwnerLeaseGeneration
                            );
                        if (
                            authorityRead is not ZLinkAuthorityReadResult.Found authority
                            || authority.Snapshot.ObjectGeneration != request.ActorGeneration
                            || authority.Snapshot.AuthorityOwnerGeneration
                                != request.ActorAuthorityOwnerGeneration
                            || authority.Snapshot.Allocation.ObjectKind
                                != ZLinkPlacementObjectKind.Actor
                            || !canonicalActorFenceValid
                            || (
                                canonical is null
                                && !StringComparer.Ordinal.Equals(
                                    authority.Snapshot.Allocation.StableType,
                                    request.ActorType
                                )
                            )
                        )
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.InvalidOperation,
                                $"Actor '{request.ActorId}' authority changed before target reservation."
                            );
                        ZLinkMeshNodeDescriptor targetDescriptor;
                        try
                        {
                            targetDescriptor =
                                (
                                    await authorityStore
                                        .ListAllMeshNodesAsync(
                                            authority.Snapshot.Allocation.Descriptor.MeshName,
                                            ct
                                        )
                                        .ConfigureAwait(false)
                                ).SingleOrDefault(candidate =>
                                    candidate.Rid == target.NodeRid
                                    && candidate.LifecycleGeneration == targetNodeGeneration
                                )
                                ?? throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.NotFound,
                                    $"Actor '{request.ActorId}' target descriptor is unavailable."
                                );
                        }
                        catch (Exception error)
                            when (canonical is not null
                                && error is not ZLinkFrameworkException
                                && error is not OperationCanceledException
                            )
                        {
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.Unavailable,
                                $"Canonical actorJoin could not read its target node descriptor.",
                                innerException: error
                            );
                        }
                        var targetFenceValid = canonical?.Request switch
                        {
                            // Entry Spot identity belongs to the node descriptor (§21.4).
                            { Entry: true } wire => target.EntrySpot is not null
                                && targetDescriptor.EntrySpotId == wire.TargetSpotId
                                && targetDescriptor.Rid == wire.TargetNodeRid
                                && targetDescriptor.LifecycleGeneration == wire.TargetNodeGeneration
                                && targetDescriptor.LifecycleGeneration
                                    == wire.TargetAuthorityOwnerGeneration
                                && targetDescriptor.LeaseGeneration > 0
                                && (ulong)targetDescriptor.LeaseGeneration
                                    == wire.TargetOwnerLeaseGeneration,
                            { } wire => target.UserSpot is not null
                                && await HasExactCanonicalUserSpotAuthorityAsync(
                                        target.TargetRid,
                                        wire,
                                        authorityStore,
                                        ct
                                    )
                                    .ConfigureAwait(false),
                            null => target.EntrySpot is not null
                                ? request.TargetSpotAuthorityOwnerGeneration == targetNodeGeneration
                                : await HasExactUserSpotAuthorityAsync(
                                        target.TargetRid,
                                        request.TargetSpotGeneration,
                                        request.TargetSpotAuthorityOwnerGeneration,
                                        authorityStore,
                                        ct
                                    )
                                    .ConfigureAwait(false),
                        };
                        if (
                            request.ActorGeneration == 0
                            || request.ActorAuthorityOwnerGeneration == 0
                            || request.PredictedPayloadBytes <= 0
                            || request.TargetSpotGeneration != targetSpotGeneration
                            || !targetFenceValid
                            || targetNodeGeneration == 0
                        )
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.InvalidOperation,
                                $"Actor '{request.ActorId}' relocation admission target changed."
                            );
                        var admittedActorType = canonical is not null
                            ? authority.Snapshot.Allocation.StableType
                            : request.ActorType;
                        if (
                            canonical is not null
                            && TryGetActorState(request.ActorId, out var existing)
                            && existing.ActorType is { } existingType
                            && !StringComparer.Ordinal.Equals(existingType, admittedActorType)
                        )
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.TypeMismatch,
                                $"Actor '{request.ActorId}' already uses actor type "
                                    + $"'{existingType}', not '{admittedActorType}'."
                            );
                        ZLinkActorRelocationRegistry.TryResolve(
                            Registration,
                            admittedActorType,
                            target.NodeRid,
                            out var relocation
                        );
                        if (relocation is null)
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.Rejected,
                                $"Actor type '{admittedActorType}' relocation policy is not registered on the target node."
                            );
                        var expectedTargetAuthorityOwnerGeneration = authority
                            .Snapshot
                            .AuthorityOwnerGeneration;
                        var payload = ZLinkRemoteActorJoinPackets.DecodeAdmissionRequestPayload(
                            request,
                            Registration.Codecs
                        );
                        var reservation = new ZLinkActorRelocationReservation(
                            canonical is null ? Guid.NewGuid().ToString("N") : request.HandoffId,
                            request.PredictedPayloadBytes,
                            target.NodeRid,
                            targetNodeGeneration,
                            targetSpotGeneration,
                            expectedTargetAuthorityOwnerGeneration,
                            request.TargetSpotAuthorityOwnerGeneration
                        );
                        ZLinkSpotActorJoinResult result;
                        if (target.UserSpot is { } userSpot)
                            result = await userSpot
                                .AdmitRemoteActorJoinAsync(request.ActorId, payload, ct)
                                .ConfigureAwait(false);
                        else if (target.EntrySpot is not null)
                            result = ZLinkSpotActorJoinResult.Accept();
                        else
                            result = ZLinkSpotActorJoinResult.Reject();
                        ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"admission_decision actor={request.ActorId} spot={spotId} accepted={result.Accepted} user_spot={target.UserSpot is not null} entry_spot={target.EntrySpot is not null}"
                        );
                        if (!result.Accepted)
                            return ZLinkRemoteActorJoinPackets.CreateAdmissionReply(
                                false,
                                result.Reply,
                                Registration.Codecs,
                                request.DeadlineUnixTimeMilliseconds
                            );
                        ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"admit_reply_built actor={request.ActorId} accepted=true"
                        );
                        return ZLinkRemoteActorJoinPackets.CreateAdmissionReply(
                            true,
                            result.Reply,
                            Registration.Codecs,
                            request.DeadlineUnixTimeMilliseconds,
                            reservation,
                            ZLinkRemoteActorJoinPackets.ConservativeReceiveChunkLimitBytes
                        );
                    },
                    cancellationToken,
                    () => target.UserSpot?.IsDisposed == true,
                    (deadline, ct) =>
                        RegisterActorJoinPrewarmAsync(
                            request.HandoffId,
                            request.ActorId,
                            request.ActorGeneration,
                            deadline,
                            ct
                        )
                )
                .ConfigureAwait(false);
        }
    }

    internal ValueTask AbortRoutedActorJoinAdmissionAsync(
        string spotId,
        ZLinkRemoteActorAdmissionAbortRequest request,
        CancellationToken cancellationToken
    )
    {
        //  Spec 15 §4.2: an explicit abort of the reservation also ends
        //  the relocation temporary queue this admission registered — any
        //  arrival still parked for it must fail exactly once rather than
        //  wait out the full admission validity window.
        ReleaseActorJoinPrewarm(request.HandoffId);
        return _actorHandoffAdmissions.AbortReservationAsync(request, spotId, cancellationToken);
    }

    internal ActorHandoffTarget ResolveActorHandoffTarget(string spotId)
    {
        var state =
            _state
            ?? throw new InvalidOperationException(
                "ZLink framework runtime is not available for actor handoff."
            );
        // Node registration and Entry activation are initialized before Running;
        // resolving a target does not require a state-lane turn.
        var entryNode = state.SpotNodes.Values.FirstOrDefault(node =>
            node.EntrySpotActivation is { } entrySpot
            && string.Equals(entrySpot.SpotId, spotId, StringComparison.Ordinal)
        );
        if (entryNode?.EntrySpotActivation is { } entrySpot)
            return new ActorHandoffTarget(spotId, entryNode.Node.RoutingId, null, entrySpot);
        var userSpot = _spots.GetActivationBySpotId(state, spotId);
        return new ActorHandoffTarget(spotId, userSpot.NodeRid, userSpot, null);
    }

    /// <summary>
    /// Spec 51 §9: a routed Actor Join resolves its factory type from the
    /// canonical Actor Authority allocation, never from the private packet's
    /// legacy ActorType field. The packet type remains an integrity assertion
    /// until this transport is replaced by canonical service wire.
    /// </summary>
    internal static async ValueTask<string> ResolveRoutedActorJoinStableTypeAsync(
        ZLinkRemoteActorJoinRequest request,
        IZLinkLocationRepository? authorityStore,
        Func<string, bool> hasLocalFactory,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(hasLocalFactory);
        if (authorityStore is null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{request.ActorId}' Join cannot read its Authority row because Location Store is unavailable."
            );

        ZLinkAuthorityReadResult read;
        try
        {
            read = await authorityStore
                .ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(request.ActorId),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception error)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{request.ActorId}' Join could not read its Authority row.",
                innerException: error
            );
        }

        if (read is not ZLinkAuthorityReadResult.Found found)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{request.ActorId}' has no Authority row for Join admission."
            );

        RoutingId sourceNodeRid;
        try
        {
            sourceNodeRid = RoutingId.From(request.SourceNodeRid);
        }
        catch (Exception error)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                $"Actor '{request.ActorId}' Join carries an invalid Authority fence.",
                innerException: error
            );
        }

        // Object/owner/lease are bounded counters. ActorNodeGeneration is a
        // full-range opaque lifecycle token, so only zero means absent.
        if (
            request.ActorGeneration == 0
            || request.ActorNodeGeneration == 0
            || request.ActorAuthorityOwnerGeneration == 0
            || request.ExpectedOwnerLeaseGeneration == 0
            || found.Snapshot.OwnerLeaseGeneration <= 0
            || found.Snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            || found.Snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.Actor
            || found.Snapshot.ObjectGeneration != request.ActorGeneration
            || found.Snapshot.Allocation.Descriptor.Rid != sourceNodeRid
            || found.Snapshot.Allocation.DescriptorLifecycleGeneration
                != request.ActorNodeGeneration
            || found.Snapshot.AuthorityOwnerGeneration != request.ActorAuthorityOwnerGeneration
            || (ulong)found.Snapshot.OwnerLeaseGeneration != request.ExpectedOwnerLeaseGeneration
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                $"Actor '{request.ActorId}' Join Authority row does not exactly match its route fence."
            );

        var stableType = found.Snapshot.Allocation.StableType;
        if (!StringComparer.Ordinal.Equals(request.ActorType, stableType))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.TypeMismatch,
                $"Actor '{request.ActorId}' Join stable type does not match its Authority row."
            );
        if (!hasLocalFactory(stableType))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                $"Actor '{request.ActorId}' Authority stable type '{stableType}' is not registered on the target node."
            );
        return stableType;
    }

    internal static async ValueTask<string> ResolveCanonicalActorJoinStableTypeAsync(
        ActorJoinRequest request,
        IZLinkLocationRepository? authorityStore,
        Func<string, bool> hasLocalFactory,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(hasLocalFactory);
        if (authorityStore is null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{request.Actor.ActorId}' Join cannot read its Authority row because Location Store is unavailable."
            );

        ZLinkAuthorityReadResult read;
        try
        {
            read = await authorityStore
                .ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(request.Actor.ActorId),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception error)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{request.Actor.ActorId}' Join could not read its Authority row.",
                innerException: error
            );
        }

        if (read is not ZLinkAuthorityReadResult.Found found)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{request.Actor.ActorId}' has no Authority row for Join admission."
            );

        // Object/owner/lease are bounded counters.  The node lifecycle token
        // is opaque full-range, so only zero is absence and all matching is
        // exact equality.
        if (
            request.Actor.ObjectGeneration == 0
            || request.ActorNodeGeneration == 0
            || request.ActorAuthorityOwnerGeneration == 0
            || request.ActorOwnerLeaseGeneration == 0
            || found.Snapshot.OwnerLeaseGeneration <= 0
            || found.Snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            || found.Snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.Actor
            || found.Snapshot.ObjectGeneration != request.Actor.ObjectGeneration
            || found.Snapshot.Allocation.Descriptor.Rid != request.Actor.NodeRid
            || found.Snapshot.Allocation.DescriptorLifecycleGeneration
                != request.ActorNodeGeneration
            || found.Snapshot.AuthorityOwnerGeneration != request.ActorAuthorityOwnerGeneration
            || (ulong)found.Snapshot.OwnerLeaseGeneration != request.ActorOwnerLeaseGeneration
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                $"Actor '{request.Actor.ActorId}' Join Authority row does not exactly match its route fence."
            );

        var stableType = found.Snapshot.Allocation.StableType;
        if (!hasLocalFactory(stableType))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                $"Actor '{request.Actor.ActorId}' Authority stable type '{stableType}' is not registered on the target node."
            );
        return stableType;
    }

    private async ValueTask ValidateActorRelocationTargetAsync(
        ZLinkRemoteActorJoinRequest request,
        ActorHandoffTarget target,
        IZLinkLocationRepository authorityStore,
        CancellationToken cancellationToken
    )
    {
        var nodeGeneration = GetSpotNodeRuntime(target.NodeRid)
            .Node.MeshStatus()
            .LifecycleGeneration;
        var spotGeneration =
            target.UserSpot?.ObjectGeneration ?? target.EntrySpot?.ObjectGeneration ?? 0;
        var targetFenceValid = target.EntrySpot is not null
            ? request.TargetSpotAuthorityOwnerGeneration == nodeGeneration
            : await HasExactUserSpotAuthorityAsync(
                    target.TargetRid,
                    request.TargetSpotGeneration,
                    request.TargetSpotAuthorityOwnerGeneration,
                    authorityStore,
                    cancellationToken
                )
                .ConfigureAwait(false);
        if (
            string.IsNullOrEmpty(request.ReservationToken)
            || request.ReservedPayloadBytes <= 0
            || request.TargetNodeRid is null
            || !request.TargetNodeRid.AsSpan().SequenceEqual(target.NodeRid.ToBytes())
            || request.TargetNodeGeneration != nodeGeneration
            || request.TargetSpotGeneration != spotGeneration
            || !targetFenceValid
            || request.ActorAuthorityOwnerGeneration is 0 or > long.MaxValue
            || request.TargetAuthorityOwnerGeneration is 0 or > long.MaxValue
            || request.TargetAuthorityOwnerGeneration != request.ActorAuthorityOwnerGeneration
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{request.ActorId}' relocation target fence changed."
            );
    }

    private static async ValueTask<bool> HasExactUserSpotAuthorityAsync(
        string spotId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        IZLinkLocationRepository authorityStore,
        CancellationToken cancellationToken
    )
    {
        var read = await authorityStore
            .ReadAuthorityAsync(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId),
                cancellationToken
            )
            .ConfigureAwait(false);
        return read is ZLinkAuthorityReadResult.Found found
            && found.Snapshot.ObjectGeneration == objectGeneration
            && found.Snapshot.AuthorityOwnerGeneration == authorityOwnerGeneration;
    }

    private static async ValueTask<bool> HasExactCanonicalUserSpotAuthorityAsync(
        string spotId,
        ActorJoinRequest request,
        IZLinkLocationRepository authorityStore,
        CancellationToken cancellationToken
    )
    {
        ZLinkAuthorityReadResult read;
        try
        {
            read = await authorityStore
                .ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Canonical actorJoin could not read target Spot '{spotId}' Authority.",
                innerException: error
            );
        }
        return read is ZLinkAuthorityReadResult.Found found
            && found.Snapshot.ObjectGeneration == request.TargetSpotGeneration
            && found.Snapshot.AuthorityOwnerGeneration == request.TargetAuthorityOwnerGeneration
            && found.Snapshot.OwnerLeaseGeneration > 0
            && (ulong)found.Snapshot.OwnerLeaseGeneration == request.TargetOwnerLeaseGeneration
            && found.Snapshot.Allocation.State == ZLinkPlacementAllocationState.Active
            && found.Snapshot.Allocation.ObjectKind is ZLinkPlacementObjectKind.UserSpot
            && found.Snapshot.Allocation.Descriptor.Rid == request.TargetNodeRid
            && found.Snapshot.Allocation.DescriptorLifecycleGeneration
                == request.TargetNodeGeneration;
    }

    private async ValueTask PrepareTransferredActorTargetAsync(
        ActorHandoffTarget target,
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState,
        CancellationToken cancellationToken
    )
    {
        if (target.UserSpot is { } userSpot)
        {
            await userSpot
                .PrepareTransferredActorJoinAndReplayAsync(actor, actorState, cancellationToken)
                .ConfigureAwait(false);
            return;
        }
    }

    private async ValueTask CompleteTransferredActorTargetLifecycleAsync(
        ActorHandoffTarget target,
        ZLinkActorRuntimeState actorState,
        string handoffId,
        ZLinkRemoteActorJoinReply reply,
        CancellationToken cancellationToken
    )
    {
        var transferredActor =
            actorState.Actor
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorState.ActorId}' has no transferred instance at commit."
            );
        var actorType =
            actorState.ActorType
            ?? throw new InvalidOperationException(
                $"Actor '{actorState.ActorId}' has no registered type during handoff."
            );
        var actorRef =
            actorState.NativeActorRef
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorState.ActorId}' has no transferred reference at commit."
            );
        // Membership §4.2: the target owns the Actor before lifecycle callbacks
        // and replay. Direct and recovered joins adopt the same committed row.
        await RequireActorRelocationLocationLifecycle(LocationLifecycle, actorState.ActorId)
            .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                actorState.RuntimeActorId,
                actorType,
                actorRef.ToNative(transferredActor.Context.MeshName),
                _ => DeactivateActorOnOwnershipLossAsync(actorState),
                cancellationToken
            )
            .ConfigureAwait(false);

        if (target.UserSpot is { } userSpot)
        {
            await userSpot
                .CompleteTransferredActorJoinLifecycleAsync(
                    actorState,
                    handoffId,
                    reply,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return;
        }

        if (target.EntrySpot is not null)
        {
            var state =
                _state
                ?? throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    "Framework runtime state is not available during Actor Join completion."
                );
            if (!actorState.Handoff.TryBeginJoinedNotification(handoffId))
            {
                _ = await actorState
                    .Handoff.WaitForPreparationAsync(handoffId, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }
            try
            {
                // Routed handoff completion is relocation infrastructure. It
                // must not wait for an application Actor turn: the relocation
                // path may already own or be waiting on the mailbox barrier.
                // Entry lifecycle dispatch detects the ambient ownership and
                // preserves the existing relocation-owned execution here.
                using var dispatch = actorState.EnterDeferredJoinExecution();
                await _spots
                    .EntrySpotActors.NotifyJoinedForRelocationAsync(
                        state,
                        transferredActor,
                        target.NodeRid,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                actorState.Handoff.CompleteJoinedNotification(handoffId, reply);
            }
            catch
            {
                actorState.Handoff.RetryJoinedNotification(handoffId);
                throw;
            }
            return;
        }

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotFound,
            $"Actor '{actorState.ActorId}' has no active handoff target."
        );
    }

    private async ValueTask CompleteFailedCommittedActorHandoffAsync(
        ZLinkActorRuntimeState actorState,
        ZLinkRemoteActorJoinRequest request,
        string spotId,
        ZLinkRemoteActorJoinReply reply,
        ZLinkRemoteActorHandoffCompletionRequest completionRequest,
        Exception lifecycleFailure,
        CancellationToken cancellationToken
    )
    {
        var ownsFailure = actorState.Handoff.FailJoinedNotification(request.HandoffId, reply);
        await _actorHandoffAdmissions
            .RecordJoinOutcomeAsync(request, spotId, reply, Registration.DefaultRequestTimeout)
            .ConfigureAwait(false);
        if (!ownsFailure)
            return;

        var ownsCompletion = await _actorHandoffAdmissions
            .TryBeginCompletionAsync(completionRequest, spotId)
            .ConfigureAwait(false);
        if (!ownsCompletion)
            return;
        try
        {
            await DeliverFailedTransferredActorJoinAsync(
                    actorState,
                    completionRequest,
                    lifecycleFailure,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            await _actorHandoffAdmissions
                .RecordCompletionAsync(completionRequest, spotId)
                .ConfigureAwait(false);
            await _actorHandoffAdmissions.CompleteAsync(request.HandoffId).ConfigureAwait(false);
        }
    }

    internal async ValueTask DeliverActorJoinCompletionAsync(
        ZLinkActorRuntimeState actorState,
        IZLinkActor actor,
        ZLinkActorJoinCompletion completion,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await actor.OnJoinCompletedAsync(completion, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception failure) when (completion is ZLinkActorJoinCompletion.Accepted)
        {
            // Seal application dispatch while the lifecycle turn is held. The committed
            // Join still settles its handoff and routes replies for work refused by the seal.
            actorState.SealFailedJoinCompletion(failure);
            if (Flow.DispatchErrorsEnabled)
                Flow.TraceDispatchError(
                    new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.ActorRelocation,
                        ZLinkDispatchMessageKind.Control,
                        ZLinkDispatchErrorReason.HandlerException,
                        ZLinkDispatchErrorAction.Drop,
                        "OnJoinCompleted",
                        ActorId: actorState.ActorId,
                        Exception: failure
                    )
                );
            TryReportUnhandledCallbackException(failure);
        }
    }

    internal async ValueTask DeliverFailedTransferredActorJoinAsync(
        ZLinkActorRuntimeState actorState,
        ZLinkRemoteActorHandoffCompletionRequest request,
        Exception failure,
        CancellationToken cancellationToken
    )
    {
        if (Flow.DispatchErrorsEnabled)
            Flow.TraceDispatchError(
                new ZLinkDispatchFailure(
                    ZLinkDispatchErrorSurface.ActorRelocation,
                    ZLinkDispatchMessageKind.Control,
                    ZLinkDispatchErrorReporter.ReasonFrom(failure),
                    ZLinkDispatchErrorAction.FailCaller,
                    "OnJoinedActor",
                    ActorId: request.ActorId,
                    Exception: failure
                )
            );
        if (request.OperationIdHigh == 0 && request.OperationIdLow == 0)
            return;

        var actor =
            actorState.Actor
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{request.ActorId}' has no transferred instance for failure completion."
            );
        var actorRef =
            actorState.NativeActorRef
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{request.ActorId}' has no current reference for failure completion."
            );
        var kind = MapPostCommitActorJoinFailure(failure);
        try
        {
            await actorState
                .ExecuteRelocationCompletionAsync(
                    actorRef.Generation,
                    token =>
                        DeliverActorJoinCompletionAsync(
                            actorState,
                            actor,
                            new ZLinkActorJoinCompletion.Failed(
                                new ZLinkActorJoinOperationId(
                                    request.OperationIdHigh,
                                    request.OperationIdLow
                                ),
                                kind
                            ),
                            token
                        ),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception deliveryFailure)
        {
            ZLinkFrameworkDebugLog.TaskFailure("actor-target-failed-completion", deliveryFailure);
        }
    }

    private ZLinkFrameworkErrorKind MapPostCommitActorJoinFailure(Exception failure) =>
        failure switch
        {
            ZLinkFrameworkException framework => framework.Kind,
            OperationCanceledException when ShutdownToken.IsCancellationRequested =>
                ZLinkFrameworkErrorKind.ShuttingDown,
            TimeoutException => ZLinkFrameworkErrorKind.DeadlineExceeded,
            _ => ZLinkFrameworkErrorKind.InternalFailure,
        };

    private Task AdmitTransferredActorPrefix(
        ZLinkActorRuntimeState actorState,
        string handoffId,
        string receiverMeshName,
        Func<ZLinkActorHandoffFrame, Task>? dispatch = null,
        long? acceptedThrough = null
    )
    {
        var start = actorState.Handoff.WaitForTargetReplayCompletionAsync(CancellationToken.None);
        return actorState.Handoff.AdmitDurablePrefix(
            handoffId,
            frame => AdmitActorHandoffFrame(actorState, frame, start, receiverMeshName, dispatch),
            acceptedThrough
        );
    }

    // Both a restored source and a committed target transfer record ownership
    // through this existing Actor FIFO admission. The returned Task is its
    // handler terminal, which the restoring lifecycle turn must not await.
    internal Task AdmitActorHandoffFrame(
        ZLinkActorRuntimeState actorState,
        ZLinkActorHandoffFrame frame,
        Task start,
        string receiverMeshName,
        Func<ZLinkActorHandoffFrame, Task>? dispatch = null
    )
    {
        var hostQueue = GetOrStartState().ApplicationJobQueue;
        var actorRef =
            actorState.NativeActorRef
            ?? throw new ZLinkRelocationDataLostException(
                "Actor reference is missing during FIFO admission."
            );
        ZLinkApplicationJobQueueLease? prepared = null;
        var record = new ZLinkActorDurableRecord(
            async ct =>
            {
                actorState.Handoff.ClaimDurableFrame(frame);
                if (frame.TargetAdmission is { IsCompletedSuccessfully: true, Result: false })
                    return;
                using var dispatchScope = actorState.EnterDispatch();
                using var invocation = ZLinkApplicationJobQueueInvocation.Enter(prepared!);
                if (dispatch is not null)
                    await dispatch(frame).ConfigureAwait(false);
                else if (actorState.LiveActivation is { } activation)
                    await activation
                        .DispatchOwnedActorFrameAsync(actorRef, frame, null, ShutdownToken)
                        .ConfigureAwait(false);
                else
                    await new ZLinkActorInboundPipeline(
                        this,
                        new ZLinkEntrySpotActorInboundEndpoint(this),
                        receiverMeshName
                    )
                        .DispatchOwnedFrameAsync(
                            ZLinkActorHandoffFrames.Restore(actorRef, [frame]),
                            null,
                            ShutdownToken
                        )
                        .ConfigureAwait(false);
            },
            async ct =>
            {
                await start.WaitAsync(ct).ConfigureAwait(false);
                if (frame.TargetAdmission is { } authorization)
                    await authorization.WaitAsync(ct).ConfigureAwait(false);
                var acquired = await hostQueue.AcquireAsync(ct, frame.Origin).ConfigureAwait(false);
                Interlocked.Exchange(ref prepared, acquired);
                if (ct.IsCancellationRequested)
                {
                    Interlocked.Exchange(ref prepared, null)?.Dispose();
                    ct.ThrowIfCancellationRequested();
                }
                acquired.MarkQueued();
            },
            () => Interlocked.Exchange(ref prepared, null)?.Dispose(),
            OnWithdrawable: withdraw => frame.Withdraw = withdraw,
            Ready: () => actorState.Handoff.DurablePrefixCanRun,
            ReportFailure: ErrorSink.CaptureGenerationReporter()
        );
        return actorState.AdmitDurablePrefix([record])[0];
    }

    private Task WaitForSessionBindingCallbackTimeoutAsync(CancellationToken cancellationToken) =>
        Task.Delay(
            Registration.SessionReplacementCallbackTimeout,
            Registration.TimeProvider,
            cancellationToken
        );

    private async ValueTask InvokeSessionBoundCallbackAsync(
        ZLinkActorRuntimeState state,
        IZLinkActor actor,
        Zlink.Framework.Contracts.Actors.ZLinkSessionBindingIdentity incoming
    )
    {
        var shutdown = ShutdownToken;
        var report = ErrorSink.CaptureRuntimeTaskReporter();
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(shutdown);
        using var timeoutCancellation = CancellationTokenSource.CreateLinkedTokenSource(shutdown);
        var deadline = WaitForSessionBindingCallbackTimeoutAsync(timeoutCancellation.Token);
        Task<Task>? callbackTerminal = null;
        async Task<bool> ObserveTimeoutAsync()
        {
            try
            {
                await deadline.ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (timeoutCancellation.IsCancellationRequested)
            {
                return false;
            }
            // Preserve terminal order even when timeout observation resumes after user code.
            if (
                Volatile.Read(ref callbackTerminal) is { IsCompletedSuccessfully: true } terminal
                && terminal.Result != deadline
            )
                return false;
            cancellation.Cancel();
            if (
                !shutdown.IsCancellationRequested
                && !state.ContextInvalidated
                && !state.IsTeardownPending
            )
                report(
                    $"session-bound-callback:{state.ActorId}",
                    new TimeoutException(
                        $"Actor '{state.ActorId}' Session bound callback timed out."
                    )
                );
            return true;
        }
        Task<bool> timeout;
        // User code can wait synchronously for cancellation. Observe its timeout before invocation,
        // without inheriting the running Actor's execution permission.
        using (ExecutionContext.SuppressFlow())
            timeout = ObserveTimeoutAsync();
        Exception? failure = null;
        try
        {
            var callback = actor.OnSessionBoundAsync(incoming, cancellation.Token).AsTask();
            Volatile.Write(ref callbackTerminal, Task.WhenAny(deadline, callback));
            // Keep the Actor turn until user code terminates, including after a timeout.
            await callback.ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            failure = exception;
        }
        timeoutCancellation.Cancel();
        var timedOut = await timeout.ConfigureAwait(false);
        if (
            failure is not null
            && !timedOut
            && !(
                failure is OperationCanceledException
                && (
                    shutdown.IsCancellationRequested
                    || state.ContextInvalidated
                    || state.IsTeardownPending
                )
            )
        )
            report($"session-bound-callback:{state.ActorId}", failure);
    }

    internal readonly record struct ActorHandoffTarget(
        string TargetRid,
        RoutingId NodeRid,
        ZLinkSpotActivation? UserSpot,
        ZLinkEntrySpotActivation? EntrySpot
    );

    internal async ValueTask ApplyBoundSessionBindAsync(
        RoutingId targetNodeRid,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        ServiceWireCodec.BoundSessionBind38 request,
        Action<RequestResult, uint, string?> reply,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var nodeRuntime = GetSpotNodeRuntime(targetNodeRid);
        var meshName = ResolveSpotNodeMeshName(nodeRuntime);
        var sessionOwner = await ResolveSessionOwnerAsync(
                nodeRuntime,
                meshName,
                sourceNodeRid,
                sourceNodeGeneration,
                cancellationToken
            )
            .ConfigureAwait(false);
        var actorId = request.Actor.Actor.ActorId.Value;
        var actorRef = new ZLinkBackendActorRef(
            targetNodeRid,
            actorId,
            request.Actor.Actor.ObjectGeneration.Value
        );
        var sessionRid = RoutingId.From(request.SessionRid.Value);
        var bindingGeneration = request.Binding switch
        {
            ServiceWireCodec.BoundSessionBindingTransitionCase0 active => active
                .BindingGeneration
                .Value,
            ServiceWireCodec.BoundSessionBindingTransitionCase1 retired => retired
                .RetiredBindingGeneration
                .Value,
            _ => throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Invalid binding transition."
            ),
        };
        var token = ZLinkActorBoundSessionBindingToken.Canonical(
            sourceNodeRid,
            sourceNodeGeneration,
            sessionOwner.OwnerId,
            sessionOwner.LeaseGeneration,
            sessionRid,
            bindingGeneration
        );
        var node = nodeRuntime.Node;
        if (!TryGetCreatedActorState(actorId, out var state))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' is unavailable for session binding."
            );
        if (request.Binding is ServiceWireCodec.BoundSessionBindingTransitionCase1)
        {
            var expected = new ZLinkActorBoundSession(
                sourceNodeRid,
                sessionRid,
                token,
                bindingGeneration,
                actorRef.Generation,
                request.Actor.ExpectedAuthorityOwnerGeneration.Value,
                ZLinkMeshName.FromBoundary(meshName, nameof(meshName)),
                request.Actor.TargetNodeGeneration.Value,
                request.Actor.ExpectedOwnerLeaseGeneration.Value,
                sourceNodeGeneration,
                0,
                sessionOwner.OwnerId,
                sessionOwner.LeaseGeneration
            );
            _actorBoundSessionCoordinator.TombstoneActorSession(
                actorId,
                expected,
                ValidateAuthority,
                () => reply(RequestResult.Ok, 0, null)
            );
            return;
        }
        if (
            node is not IZLinkBackendLocalActorAuthorityReader authorityReader
            || !authorityReader.TryGetLocalActorAuthority(actorRef, out _, out var ownerLease)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' authority is unavailable."
            );
        ZLinkActorSessionBindingTransition ReplaceBinding() =>
            _actorBoundSessionCoordinator.ReplaceActorSessionBinding(
                actorId,
                sourceNodeRid,
                sessionRid,
                token,
                bindingGeneration,
                actorRef.Generation,
                request.Actor.ExpectedAuthorityOwnerGeneration.Value,
                meshName,
                request.Actor.TargetNodeGeneration.Value,
                ownerLease,
                sourceNodeGeneration,
                0,
                sessionOwner.OwnerId,
                sessionOwner.LeaseGeneration,
                ValidateAuthority,
                () => reply(RequestResult.Ok, 0, null)
            );

        var actorForCallbackCheck =
            state.Actor
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' is unavailable for session binding."
            );
        var actorInterfaceMap = actorForCallbackCheck
            .GetType()
            .GetInterfaceMap(typeof(IZLinkActor));
        bool HasCallback(string name)
        {
            for (var index = 0; index < actorInterfaceMap.InterfaceMethods.Length; index++)
                if (actorInterfaceMap.InterfaceMethods[index].Name == name)
                    return actorInterfaceMap.TargetMethods[index].DeclaringType
                        != typeof(IZLinkActor);
            return false;
        }
        var hasSessionBoundCallback = HasCallback(nameof(IZLinkActor.OnSessionBoundAsync));
        var hasDuplicateBindCallback = HasCallback(nameof(IZLinkActor.OnDuplicateBindAsync));
        bool NeedsDuplicateDecision(out ZLinkActorBoundSession current) =>
            state.TryGetBoundSession(out current)
            && !current.IsSamePhysicalSessionOwner(sourceNodeRid, sourceNodeGeneration, sessionRid)
            && hasDuplicateBindCallback;
        if (!NeedsDuplicateDecision(out _) && !hasSessionBoundCallback)
        {
            ScheduleReplacementNotification(ReplaceBinding());
            return;
        }

        var incomingIdentity = new Zlink.Framework.Contracts.Actors.ZLinkSessionBindingIdentity(
            sourceNodeRid,
            sourceNodeGeneration,
            bindingGeneration
        );
        var bindingCommitted = new TaskCompletionSource<ZLinkActorSessionBindingTransition>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var callbackCancellation = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken
        );
        var callbackStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var decision = 0;
        var callbackTask = state
            .ExecuteLifecycleCallbackAsync(
                async _ =>
                {
                    var actor =
                        state.Actor
                        ?? throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            $"Actor '{actorId}' is unavailable for session binding."
                        );
                    string? rejectionMessage = null;
                    if (NeedsDuplicateDecision(out var currentBinding))
                    {
                        var currentIdentity =
                            new Zlink.Framework.Contracts.Actors.ZLinkSessionBindingIdentity(
                                currentBinding.SessionNodeRid
                                    ?? throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.Unavailable,
                                        $"Actor '{actorId}' current Session owner is unavailable."
                                    ),
                                currentBinding.SessionOwnerNodeGeneration,
                                currentBinding.BindingGeneration
                            );
                        callbackStarted.TrySetResult();
                        try
                        {
                            rejectionMessage = await actor
                                .OnDuplicateBindAsync(
                                    currentIdentity,
                                    incomingIdentity,
                                    callbackCancellation.Token
                                )
                                .ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (Volatile.Read(ref decision) == 2)
                        {
                            return false;
                        }
                    }
                    if (Interlocked.CompareExchange(ref decision, 1, 0) != 0)
                        return false;
                    if (!string.IsNullOrEmpty(rejectionMessage))
                    {
                        reply(RequestResult.Rejected, 0, rejectionMessage);
                        return true;
                    }
                    bindingCommitted.TrySetResult(ReplaceBinding());
                    if (hasSessionBoundCallback)
                        await InvokeSessionBoundCallbackAsync(state, actor, incomingIdentity)
                            .ConfigureAwait(false);
                    return false;
                },
                cancellationToken
            )
            .AsTask();
        using var timeoutCancellation = new CancellationTokenSource();
        async Task<bool> WaitCallbackTimeoutAsync()
        {
            if (
                await Task.WhenAny(callbackStarted.Task, callbackTask, bindingCommitted.Task)
                    .ConfigureAwait(false) != callbackStarted.Task
            )
                return false;
            await WaitForSessionBindingCallbackTimeoutAsync(timeoutCancellation.Token)
                .ConfigureAwait(false);
            return true;
        }
        var callbackTimeout = WaitCallbackTimeoutAsync();
        var terminal = await Task.WhenAny(callbackTask, bindingCommitted.Task, callbackTimeout)
            .ConfigureAwait(false);
        if (
            terminal == callbackTimeout
            && !bindingCommitted.Task.IsCompleted
            && await callbackTimeout.ConfigureAwait(false)
            && Interlocked.CompareExchange(ref decision, 2, 0) == 0
        )
        {
            callbackCancellation.Cancel();
            reply(RequestResult.TimedOut, 0, null);
            ZLinkUnawaitedSubmit.Observe(
                new ValueTask(callbackTask),
                $"duplicate-bind-callback:{actorId}",
                ErrorSink
            );
            return;
        }
        await Task.WhenAny(callbackTask, bindingCommitted.Task).ConfigureAwait(false);
        timeoutCancellation.Cancel();
        if (bindingCommitted.Task.IsCompleted)
        {
            ScheduleReplacementNotification(await bindingCommitted.Task.ConfigureAwait(false));
            ZLinkUnawaitedSubmit.Observe(
                new ValueTask(callbackTask),
                $"session-bind-callback:{actorId}",
                ErrorSink
            );
            return;
        }
        if (await callbackTask.ConfigureAwait(false))
            return;
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            $"Actor '{actorId}' duplicate bind callback timed out."
        );

        void ScheduleReplacementNotification(ZLinkActorSessionBindingTransition replacement)
        {
            if (
                replacement.Changed
                && replacement.Previous is { } previous
                && previous.SessionNodeRid is { } previousSessionNodeRid
                && !previous.IsSamePhysicalSessionOwner(
                    sourceNodeRid,
                    sourceNodeGeneration,
                    sessionRid
                )
            )
            {
                var notification = new ZLinkServiceWireCodec.BoundSessionReplacedRecord(
                    new(
                        actorId,
                        actorRef.Generation,
                        targetNodeRid,
                        request.Actor.TargetNodeGeneration.Value,
                        request.Actor.ExpectedAuthorityOwnerGeneration.Value,
                        ownerLease
                    ),
                    new(
                        previousSessionNodeRid,
                        previous.SessionOwnerNodeGeneration,
                        previous.SessionOwnerId,
                        previous.SessionOwnerLeaseGeneration,
                        previous.SessionRid,
                        previous.BindingGeneration
                    )
                );
                ScheduleBoundSessionReplacedNotification(
                    node,
                    previousSessionNodeRid,
                    notification
                );
            }
        }

        void ValidateAuthority(ZLinkActorRuntimeState current)
        {
            if (
                RoutingId.From(request.Actor.TargetNodeRid.Value) != targetNodeRid
                || node.LifecycleGeneration != request.Actor.TargetNodeGeneration.Value
                || current.IsDispatchBlocked
                || current.Actor is null
                || current.NativeActorRef != actorRef
                || node is not IZLinkBackendLocalActorAuthorityReader reader
                || !reader.TryGetLocalActorAuthority(actorRef, out var authority, out _)
                || authority != request.Actor.ExpectedAuthorityOwnerGeneration.Value
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actorId}' session binding authority is unavailable."
                );
        }
    }

    /// <summary>
    /// Session-Actor binding §4: the Session owner identity is the owner host's MeshNode
    /// descriptor value. Ingress has authenticated the remote source lifecycle; the live
    /// descriptor must match it and pass the Location runtime §4.1 owner lease check.
    /// </summary>
    private async ValueTask<ZLinkServiceWireCodec.RequestSourceFence> ResolveSessionOwnerAsync(
        ZLinkSpotNodeRuntime nodeRuntime,
        string meshName,
        RoutingId sessionNodeRid,
        ulong sessionNodeGeneration,
        CancellationToken cancellationToken
    )
    {
        if (sessionNodeRid == nodeRuntime.Node.RoutingId)
            return
                nodeRuntime.LocalSessionOwner is { } local
                && local.NodeGeneration == sessionNodeGeneration
                ? local
                : throw SessionOwnerUnavailable(sessionNodeRid);
        if (
            Services.GetService(typeof(IZLinkMeshNodeLocationResolver))
            is not IZLinkMeshNodeLocationResolver resolver
        )
            throw SessionOwnerUnavailable(sessionNodeRid);
        var descriptor =
            (
                await resolver
                    .ListLiveMeshNodesAsync(meshName, cancellationToken)
                    .ConfigureAwait(false)
            ).FirstOrDefault(candidate =>
                candidate.Rid == sessionNodeRid
                && candidate.LifecycleGeneration == sessionNodeGeneration
            ) ?? throw SessionOwnerUnavailable(sessionNodeRid);
        return new(
            descriptor.OwnerId,
            checked((ulong)descriptor.LeaseGeneration),
            sessionNodeRid,
            sessionNodeGeneration
        );
    }

    private static ZLinkFrameworkException SessionOwnerUnavailable(RoutingId sessionNodeRid) =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Session owner '{sessionNodeRid}' has no live MeshNode descriptor for its lifecycle.",
            ZLinkRetryAdvice.RetryAfterBackoff
        );

    private static bool HasExactAdmittedNodeLifecycle(
        IZLinkBackendSpotNode node,
        RoutingId nodeRid,
        ulong nodeGeneration
    ) => MatchesAdmittedNodeLifecycle(node.MeshStatus(), node.MeshPeers(), nodeRid, nodeGeneration);

    internal static bool MatchesAdmittedNodeLifecycle(
        MeshNodeStatus local,
        IReadOnlyList<MeshNodePeer> peers,
        RoutingId nodeRid,
        ulong nodeGeneration
    )
    {
        if (nodeGeneration == 0)
            return false;
        if (local.RoutingId == nodeRid)
            return local.LifecycleGeneration == nodeGeneration;
        return peers.Any(peer =>
            peer.IsAdmitted
            && peer.RoutingId == nodeRid
            && peer.LifecycleGeneration == nodeGeneration
        );
    }

    internal static string ResolveSpotNodeMeshName(ZLinkSpotNodeRuntime node) =>
        node.Registration.SpotMeshChannelName ?? node.Registration.SpotNodeName;

    internal ValueTask<ZLinkSpotActivation?> JoinActorToSpotAsync(
        ZLinkSpotActivation activation,
        IZLinkActor actor,
        CancellationToken cancellationToken = default
    )
    {
        return _actorSessionManager.JoinActorToSpotAsync(activation, actor, cancellationToken);
    }

    internal ValueTask<ZLinkSpotActivation?> CommitActorToSpotAsync(
        ZLinkSpotActivation activation,
        IZLinkActor actor,
        Func<CancellationToken, ValueTask> commitAuthority,
        Action publishTargetMembership,
        CancellationToken cancellationToken = default
    )
    {
        return _actorSessionManager.CommitActorToSpotAsync(
            activation,
            actor,
            commitAuthority,
            publishTargetMembership,
            cancellationToken
        );
    }

    internal ValueTask RestoreActorSpotAfterFailedCommitAsync(
        ZLinkSpotActivation failedTarget,
        ZLinkSpotActivation? previousActivation,
        IZLinkActor actor,
        CancellationToken cancellationToken = default
    )
    {
        return _actorSessionManager.RestoreActorSpotAfterFailedCommitAsync(
            failedTarget,
            previousActivation,
            actor,
            cancellationToken
        );
    }

    internal ValueTask AttachActorAsync(
        IZLinkActor actor,
        IZLinkStream stream,
        CancellationToken cancellationToken = default
    )
    {
        return _actorSessionManager.AttachActorAsync(actor, stream, cancellationToken);
    }

    internal ValueTask DisconnectActorAsync(
        IZLinkActor actor,
        IZLinkStream stream,
        CancellationToken cancellationToken = default
    )
    {
        return _actorSessionManager.DisconnectActorAsync(actor, stream, cancellationToken);
    }

    internal ValueTask SubmitActorAsync(
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Message payload,
        CancellationToken cancellationToken = default
    ) => SubmitActorAsync(actor, header, payload, relocationReplay: false, cancellationToken);

    internal ValueTask SubmitActorAsync(
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken = default
    )
    {
        return _actorSessionManager.SubmitActorAsync(
            actor,
            header,
            payload,
            relocationReplay,
            cancellationToken
        );
    }

    internal ValueTask SubmitActorAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid
    )
    {
        return _actorSessionManager.SubmitActorAsync(
            actor,
            state,
            header,
            payload,
            relocationReplay,
            cancellationToken,
            sourceSessionRid
        );
    }

    internal ValueTask<CreateActorResult> CreateLocalActorAsync(
        string actorId,
        string actorType,
        CancellationToken cancellationToken = default
    )
    {
        return CreateLocalActorAsync(actorId, actorType, ZLinkMessage.Empty, cancellationToken);
    }

    internal ValueTask<CreateActorResult> CreateLocalActorAsync(
        string actorId,
        string actorType,
        ZLinkMessage createRequest,
        CancellationToken cancellationToken = default
    )
    {
        return CreateLocalActorAsync(
            actorId,
            actorType,
            createRequest,
            ZLinkActorClaimMode.NewOwner,
            cancellationToken
        );
    }

    private async ValueTask<CreateActorResult> CreateLocalActorAsync(
        string actorId,
        string actorType,
        ZLinkMessage createRequest,
        ZLinkActorClaimMode claimMode,
        CancellationToken cancellationToken
    )
    {
        var result = await _actorSessionManager
            .CreateAndBindActorAsync(
                actorId,
                actorType,
                createRequest,
                claimMode,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (result.Created)
        {
            var state = GetOrCreateActorState(result.Actor.Context.ActorId);
            var nativeRef =
                state.NativeActorRef
                ?? throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NotFound,
                    $"Actor '{result.Actor.Context.ActorId}' does not have a native Actor ref after creation."
                );
            var response = await NotifyEntrySpotActorCreatedAsync(
                    result.Actor,
                    result.CreateRequest,
                    nativeRef.NodeRid,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (!response.Accepted)
            {
                await DestroyActorAsync(nativeRef.NodeRid, result.Actor, CancellationToken.None)
                    .ConfigureAwait(false);
            }

            return result with
            {
                Response = response,
            };
        }

        return result;
    }

    internal ValueTask<CreateActorResult> CreateActorAsync(
        string actorId,
        string actorType,
        CancellationToken cancellationToken = default
    )
    {
        return CreateActorAsync(actorId, actorType, ZLinkMessage.Empty, cancellationToken);
    }

    internal ValueTask<CreateActorResult> CreateActorAsync(
        string actorId,
        string actorType,
        ZLinkMessage createRequest,
        CancellationToken cancellationToken = default
    )
    {
        _drainAdmission.RequireActorAdmission();
        return _actorSessionManager.CreateActorAsync(
            actorId,
            actorType,
            createRequest,
            cancellationToken
        );
    }

    internal async ValueTask<CreateActorResult> PrepareReservedActorAsync(
        string actorId,
        string actorType,
        ZLinkMessage createRequest,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        CancellationToken cancellationToken
    )
    {
        var result = await _actorSessionManager
            .PrepareReservedActorAsync(
                actorId,
                actorType,
                createRequest,
                objectGeneration,
                authorityOwnerGeneration,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (!result.Created)
            return result;

        var state = GetOrCreateActorState(actorId);
        var nativeRef =
            state.NativeActorRef
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorId}' does not have a native Actor ref after reserved creation."
            );
        var response = await NotifyEntrySpotActorCreatedAsync(
                result.Actor,
                createRequest,
                nativeRef.NodeRid,
                cancellationToken,
                durableCreation: true
            )
            .ConfigureAwait(false);
        return result with { Response = response };
    }

    internal void PublishReservedActor(string actorId) =>
        _actorSessionManager.PublishReservedActor(actorId);

    internal async ValueTask PublishCreatedReservedActorAsync(
        string actorId,
        string actorType,
        ActorRef committedActor,
        CancellationToken cancellationToken,
        ZLinkAuthoritySnapshot? committedAuthority = null
    )
    {
        _locationRuntime?.EnsureOwnerAdmissionOpen();
        var state = GetOrCreateActorState(actorId);
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_state_commit_check actor={actorId} committed_generation={committedActor.ObjectGeneration} committed_node={committedActor.NodeRid} actor_present={state.Actor is not null} native_generation={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(state.NativeActorRef?.Generation)} native_node={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(state.NativeActorRef?.NodeRid)} retired_generation={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(state.RetiredLocalActorRef?.Generation)} blocked={state.IsDispatchBlocked}"
        );
        if (
            state.Actor is null
            || state.NativeActorRef is not { } nativeActor
            || nativeActor.Generation != committedActor.ObjectGeneration
            || nativeActor.NodeRid != committedActor.NodeRid
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorId}' reserved creation is not materialized on its committed owner."
            );

        if (LocationLifecycle is { } locations)
        {
            if (committedAuthority is { } snapshot)
                await locations
                    .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                        actorId,
                        actorType,
                        committedActor,
                        snapshot,
                        _ => DeactivateActorOnOwnershipLossAsync(state)
                    )
                    .ConfigureAwait(false);
            else
                await locations
                    .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                        actorId,
                        actorType,
                        committedActor,
                        _ => DeactivateActorOnOwnershipLossAsync(state),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
        }

        _actorSessionManager.PublishReservedActor(actorId);
    }

    internal ValueTask DiscardReservedActorAsync(
        string actorId,
        CancellationToken cancellationToken = default
    ) =>
        _actorSessionManager.RollbackTransferredActorAsync(
            actorId,
            cancellationToken,
            startTeardownReconciliation: true
        );

    internal ValueTask<IZLinkActor?> FindActorAsync(
        string actorId,
        CancellationToken cancellationToken = default
    )
    {
        return _actorSessionManager.FindActorAsync(actorId, cancellationToken);
    }

    internal bool TryGetCreatedActor(string actorId, string actorType, out IZLinkActor actor)
    {
        return _actorSessionManager.TryGetCreatedActor(actorId, actorType, out actor);
    }

    internal bool TryGetCreatedActorState(string actorId, out ZLinkActorRuntimeState state)
    {
        return _actorSessionManager.TryGetCreatedActorState(actorId, out state);
    }

    internal bool TryGetCreatedActorState(
        string actorId,
        string actorType,
        out ZLinkActorRuntimeState state
    )
    {
        return _actorSessionManager.TryGetCreatedActorState(actorId, actorType, out state);
    }

    internal ValueTask<ZLinkActorReply> SubmitActorForReplyAsync(
        string actorId,
        ZlinkStreamHeader header,
        Message payload,
        CancellationToken cancellationToken = default,
        Action<ZLinkActorReply>? registerReply = null
    ) =>
        SubmitActorForReplyAsync(
            actorId,
            header,
            payload,
            relocationReplay: false,
            cancellationToken,
            registerReply
        );

    internal ValueTask<ZLinkActorReply> SubmitActorForReplyAsync(
        string actorId,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken = default,
        Action<ZLinkActorReply>? registerReply = null
    )
    {
        return _actorSessionManager.SubmitActorForReplyAsync(
            actorId,
            header,
            payload,
            relocationReplay,
            cancellationToken,
            registerReply
        );
    }

    internal ValueTask<ZLinkActorReply> SubmitActorForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid
    )
    {
        return _actorSessionManager.SubmitActorForReplyAsync(
            actor,
            state,
            header,
            payload,
            relocationReplay,
            cancellationToken,
            sourceSessionRid
        );
    }

    internal ValueTask SubmitActorByIdAsync(
        string actorId,
        ZlinkStreamHeader header,
        Message payload,
        CancellationToken cancellationToken,
        Action? releaseIngress
    )
    {
        return _actorSessionManager.SubmitActorByIdAsync(
            actorId,
            header,
            payload,
            cancellationToken,
            releaseIngress
        );
    }

    internal ValueTask NotifyActorDisconnectedByIdAsync(
        string actorId,
        CancellationToken cancellationToken = default,
        bool callerOwnsDispatchTurn = false
    )
    {
        return _actorSessionManager.NotifyDisconnectedByIdAsync(
            actorId,
            cancellationToken,
            callerOwnsDispatchTurn
        );
    }

    internal async ValueTask NotifyActorDisconnectedAsync(
        ZLinkSessionBindingEntry binding,
        CancellationToken cancellationToken = default
    )
    {
        var nodeRuntime = GetMeshNodeRuntime(binding.MeshName);

        try
        {
            await _actorBoundSessionCoordinator
                .NotifyDisconnectedAsync(
                    binding,
                    nodeRuntime.Node,
                    nodeRuntime.LocalRequestSource,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            RemoveActorSessionBinding(binding.ActorRef.ActorId, binding.BindingToken);
        }
    }

    internal ZLinkActorRuntimeState GetOrCreateActorState(string actorId)
    {
        return _actorSessionManager.GetOrCreateState(actorId);
    }

    internal ValueTask<ZLinkActorRuntimeState> GetOrCreateActorStateAsync(string actorId) =>
        _actorSessionManager.GetOrCreateStateAsync(actorId);

    internal async ValueTask<Zlink.Framework.Runtime.Handlers.ZLinkScopedHandlerInstanceOwner> ResolveActorHandlerInstancesAsync(
        IZLinkActor actor
    )
    {
        var state = await GetOrCreateActorStateAsync(actor.Context.ActorId).ConfigureAwait(false);
        return state.HandlerInstances;
    }

    internal ValueTask InvalidateSpotActorRuntimeAsync(ZLinkSpotActivation activation) =>
        _actorSessionManager.InvalidateSpotActorRuntimeAsync(activation);

    internal bool TryGetActorState(string actorId, out ZLinkActorRuntimeState state)
    {
        return _actorSessionManager.TryGetState(actorId, out state!);
    }

    internal ValueTask DeactivateActorOnOwnershipLossAsync(ZLinkActorRuntimeState state) =>
        _actorSessionManager.DeactivateActorOnOwnershipLossAsync(state);

    internal ZLinkLocationLifecycle? LocationLifecycle => _locationLifecycle;

    internal ZLinkSessionBindingEntry[] BindSessionActor(
        string actorId,
        ZLinkSessionContext context,
        string bindingToken,
        ZLinkSessionActor actorRef,
        ulong bindingGeneration,
        ZLinkSessionBindingRoute route,
        ulong sessionOwnerNodeGeneration,
        RoutingId sessionOwnerNodeRid = default,
        string sessionOwnerId = "",
        ulong sessionOwnerLeaseGeneration = 0,
        Action<IReadOnlyList<ZLinkSessionBindingEntry>>? preparePublish = null,
        Action<ZLinkSessionBindingEntry, IReadOnlyList<ZLinkSessionBindingEntry>>? afterPublish =
            null
    )
    {
        return _actorBoundSessionCoordinator.BindSessionActor(
            actorId,
            context,
            bindingToken,
            actorRef,
            bindingGeneration,
            route,
            sessionOwnerNodeGeneration,
            sessionOwnerNodeRid,
            sessionOwnerId,
            sessionOwnerLeaseGeneration,
            preparePublish,
            afterPublish
        );
    }

    internal ulong NextSessionBindingGeneration() =>
        _actorBoundSessionCoordinator.NextBindingGeneration();

    internal bool TryAcceptSessionActorFrame(
        string actorId,
        string bindingToken,
        out ulong acceptedHighWater
    )
    {
        var acceptance = ZLinkStateLaneWait.AwaitStateLane(
            AcceptSessionActorFrameAsync(actorId, bindingToken)
        );
        acceptedHighWater = acceptance.AcceptedHighWater;
        return acceptance.Accepted;
    }

    internal ValueTask<ZLinkSessionFrameAcceptance> AcceptSessionActorFrameAsync(
        string actorId,
        string bindingToken
    ) => _actorBoundSessionCoordinator.AcceptSessionFrameAsync(actorId, bindingToken);

    internal ValueTask<ZLinkSessionOneWayAcceptance> AcceptOneWaySessionActorFrameAsync(
        string actorId,
        string bindingToken,
        Func<ulong, ZLinkHeldSessionRelay> createHeld
    ) =>
        _actorBoundSessionCoordinator.AcceptOneWaySessionFrameAsync(
            actorId,
            bindingToken,
            createHeld
        );

    internal ValueTask<bool> WaitForSessionActorRouteAvailableAsync(
        string actorId,
        string bindingToken,
        CancellationToken cancellationToken
    ) =>
        _actorBoundSessionCoordinator.WaitForSessionRouteAvailableAsync(
            actorId,
            bindingToken,
            cancellationToken
        );

    internal ZLinkSessionRouteCommitResult CommitSessionActorRoute(
        ZLinkSessionRouteCommit request
    ) => _actorBoundSessionCoordinator.CommitSessionRoute(request);

    internal ValueTask<ZLinkSessionRouteSealResult> SealSessionActorRouteAsync(
        ZLinkSessionRouteSeal request,
        CancellationToken cancellationToken
    ) => _actorBoundSessionCoordinator.SealSessionRouteAsync(request, cancellationToken);

    internal ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord?> SealCanonicalSessionActorRouteAsync(
        ZLinkServiceWireCodec.SessionRelocationSealRecord request,
        CancellationToken cancellationToken
    ) =>
        _actorBoundSessionCoordinator.SealCanonicalSessionRouteAsync(
            request,
            cancellationToken,
            () => RequestSessionRelocationTargetRoute(request)
        );

    private void RequestSessionRelocationTargetRoute(
        ZLinkServiceWireCodec.SessionRelocationSealRecord request
    )
    {
        var node = TryGetSpotNodeRuntime(request.Session.SessionOwnerNodeRid);
        if (
            _autoConnect is null
            || node is null
            || request.TargetNodeRid == node.Node.RoutingId
            || node.Node.ObservePeerRoute(
                request.TargetNodeRid,
                request.TargetNodeGeneration
            ).ReadyGeneration != 0
        )
            return;
        TryRunDetached(
            "session-relocation-peer-reconcile",
            token =>
                _autoConnect.ReconcilePeerAsync(
                    node.Registration.SpotMeshChannelName ?? node.Registration.SpotNodeName,
                    request.TargetNodeRid,
                    token
                )
        );
    }

    internal bool RouteCanonicalSessionActor(
        ZLinkServiceWireCodec.SessionRelocationRouteRecord request,
        ZLinkSessionRelocationAuthenticatedRoute authenticatedRoute
    ) => _actorBoundSessionCoordinator.RouteCanonicalSession(request, authenticatedRoute);

    internal ValueTask RouteCanonicalSessionActorAsync(
        ZLinkServiceWireCodec.SessionRelocationRouteRecord request,
        ZLinkSessionRelocationAuthenticatedRoute authenticatedCandidate,
        CancellationToken cancellationToken
    ) =>
        _actorBoundSessionCoordinator.RouteCanonicalSessionAsync(
            request,
            authenticatedCandidate,
            cancellationToken
        );

    internal void CompleteAcceptedSessionActorFrame(string actorId, string bindingToken) =>
        ZLinkStateLaneWait.AwaitStateLane(
            CompleteAcceptedSessionActorFrameAsync(actorId, bindingToken)
        );

    internal ValueTask CompleteAcceptedSessionActorFrameAsync(
        string actorId,
        string bindingToken
    ) => _actorBoundSessionCoordinator.CompleteAcceptedSessionFrameAsync(actorId, bindingToken);

    internal string TrackRemoteSessionActorRequest(
        string actorId,
        ulong requestId,
        string bindingToken
    ) => _actorBoundSessionCoordinator.TrackRemoteSessionRequest(actorId, requestId, bindingToken);

    internal void CompleteRemoteSessionActorRequest(
        string actorId,
        ulong objectGeneration,
        string bindingToken,
        ulong requestId
    ) =>
        _actorBoundSessionCoordinator.CompleteRemoteSessionRequest(
            actorId,
            objectGeneration,
            bindingToken,
            requestId
        );

    internal bool AbortSessionActorRouteSeal(ZLinkSessionRouteSeal request) =>
        _actorBoundSessionCoordinator.AbortSessionRouteSeal(request);

    internal bool UnsealCommittedSessionActorRoute(ZLinkSessionRouteCommit request) =>
        _actorBoundSessionCoordinator.UnsealCommittedSessionRoute(request);

    internal void StopSessionEgress(ZLinkSessionContext context) =>
        _actorBoundSessionCoordinator.StopSessionEgress(context);

    internal ValueTask UnbindSessionActorAsync(
        string actorId,
        ZLinkSessionContext context,
        string bindingToken
    ) => _actorBoundSessionCoordinator.UnbindSessionActorAsync(actorId, context, bindingToken);

    internal void UnbindSessionActor(
        string actorId,
        ZLinkSessionContext context,
        string bindingToken
    )
    {
        _actorBoundSessionCoordinator.UnbindSessionActor(actorId, context, bindingToken);
    }

    /// <summary>Actor-node entry for a relayed session frame whose bound actor
    /// migrated here: dispatches it through the standard actor inbound
    /// pipeline. The frame carries the session identity, so the dispatch
    /// binds the remote session route and replies travel back over the
    /// bound-session push relay.</summary>
    internal async ValueTask DispatchRemoteActorFrameAsync(
        string actorId,
        ulong actorGeneration,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        RoutingId authenticatedRelayNodeRid,
        RoutingId relayNodeRid,
        ulong relayNodeGeneration,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        RoutingId sourceSessionRid,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource,
        byte[] applicationMetadata,
        MeshOperationId operationId,
        byte messageFollowHopCount,
        ulong replyRequestId,
        uint replyFlags,
        string? replyCapability,
        ulong deadlineUnixMs,
        byte[] header,
        byte[] body,
        CancellationToken cancellationToken
    )
    {
        // Core represents an unbounded operation as ulong.MaxValue. The
        // Framework relay contract represents the same state as zero.
        deadlineUnixMs = ZLinkMeshRecordAdapters.NormalizeDeadline(deadlineUnixMs);
        // The relay target is this node. Preserve the generation carried by
        // the incoming stale route instead of reading NativeActorRef: during
        // a chained transfer that state already points at the next owner, and
        // replacing the incoming identity would bypass this node's Message
        // Use the Message Follow route before attempting blocked local dispatch.
        var targetNodeRuntime = GetSpotNodeRuntime(targetNodeRid);
        var targetNode = targetNodeRuntime.Node;
        //  These throws run inside a one-way route send handler, so the
        //  exception never reaches the original requester: the frame just
        //  disappears and the caller waits out its deadline.
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"remote_frame_dispatch actor={actorId} node_gen={targetNode.LifecycleGeneration}/{targetNodeGeneration} authority_gen={authorityOwnerGeneration} lease_gen={ownerLeaseGeneration}"
        );
        var hasBoundSessionFence = ZLinkActorBoundSessionHandoffMetadata.TryDecode(
            applicationMetadata,
            out var boundSessionFence
        );
        if (
            targetNode.LifecycleGeneration != targetNodeGeneration
            || authorityOwnerGeneration == 0
            || (!hasBoundSessionFence && ownerLeaseGeneration == 0)
        )
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' session relay target lifecycle is stale."
            );
        }
        if (
            authenticatedRelayNodeRid.IsEmpty
            || relayNodeRid.IsEmpty
            || authenticatedRelayNodeRid != relayNodeRid
            || !HasExactAdmittedNodeLifecycle(
                targetNode,
                authenticatedRelayNodeRid,
                relayNodeGeneration
            )
        )
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' relay peer identity is stale."
            );
        }
        var state = GetOrCreateActorState(actorId);
        var incomingActorRef = new ZLinkBackendActorRef(targetNodeRid, actorId, actorGeneration);
        var actorRef = hasBoundSessionFence
            ? incomingActorRef
            : state.NativeActorRef ?? incomingActorRef;
        var routeContext = new ZLinkBackendActorRouteContext(
            operationId,
            messageFollowHopCount,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration,
            replyRequestId,
            replyFlags,
            replyCapability,
            deadlineUnixMs,
            IsBoundSessionRoute: hasBoundSessionFence
        );
        var relayedHeader = routeContext.IsDirectRoute
            ? null
            : ZLinkStreamProtocolDefaults.DecodeHeader(header);
        // Disconnect uses Request so the Session owner can receive its terminal reply. Its exact
        // identity body and relay fence distinguish it from an application Request with this name.
        var isSessionDisconnected =
            hasBoundSessionFence
            && relayedHeader is not null
            && ZLinkActorBoundSessionRelay.IsSessionDisconnectedRelay(
                relayedHeader,
                body,
                sourceNodeRid,
                sourceNodeGeneration,
                boundSessionFence.BindingGeneration
            );
        ValidateRemoteActorFrameSource(
            actorId,
            routeContext,
            sourceNodeRid,
            sourceNodeGeneration,
            requestSource
        );
        if (routeContext.IsDirectRoute)
        {
            if (messageFollowHopCount is 0 or > 8)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actorId}' direct relay hop count is invalid."
                );
        }
        else if (
            !hasBoundSessionFence
            || boundSessionFence.ActorId != actorId
            || boundSessionFence.SessionRid != sourceSessionRid
            || messageFollowHopCount != 0
            || (
                (replyRequestId != 0 || replyFlags != 0)
                && !ZLinkActorBoundSessionRelay.IsNoBindRequest(replyRequestId, replyFlags)
            )
            || boundSessionFence.ActorGeneration != actorGeneration
            || (
                !state.TryGetBoundSessionForInbound(out var session)
                || session.SessionOwnerNodeGeneration != sourceNodeGeneration
                || session.BindingGeneration != boundSessionFence.BindingGeneration
                || !ZLinkActorBoundSessionRelay.MatchesRelaySource(
                    session,
                    sourceNodeRid,
                    sourceSessionRid
                )
            ) && !isSessionDisconnected
        )
        {
            //  A replaced incarnation never comes back, so this is NotFound
            //  (DoNotRetry) rather than Unavailable (RetryAfterBackoff).
            var staleIdentity = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorId}' session relay authority identity is stale."
            );
            //  This runs inside a one-way route send handler, so throwing here
            //  only reaches the dispatch error sink and the requester waits out
            //  its deadline. Spec 20 requires the relay to end with a typed
            //  stale error, so answer the request before giving up on it.
            await ZLinkActorBoundSessionRelay
                .ReplyStaleActorAsync(
                    this,
                    actorRef,
                    sourceNodeRid,
                    sourceSessionRid,
                    replyRequestId,
                    replyFlags,
                    replyCapability,
                    relayedHeader!,
                    staleIdentity,
                    cancellationToken
                )
                .ConfigureAwait(false);
            // The relay has either sent the typed stale response or dropped a
            // one-way frame. Do not surface the expected stale identity as a
            // second dispatch failure; the old owner must not be retried.
            return;
        }
        if (!routeContext.IsDirectRoute)
        {
            var inboundHeader = relayedHeader!;
            // Application frames carry the Session owner's sequence and
            // advance the route watermark before handoff capture. The
            // disconnect control record carries the last accepted sequence
            // as its binding fence and has no application sequence of its own.
            if (
                !isSessionDisconnected
                && !state.RecordRelocatedSessionAccepted(
                    sourceSessionRid,
                    boundSessionFence.SessionSequence
                )
            )
            {
                var staleSequence = new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Actor '{actorId}' session relay sequence is stale."
                );
                if (
                    inboundHeader.Kind == ZlinkStreamMessageKind.Request
                    && inboundHeader.RequestSeq is not null
                )
                {
                    if (Flow.DispatchErrorsEnabled)
                        Flow.TraceDispatchError(
                            new ZLinkDispatchFailure(
                                ZLinkDispatchErrorSurface.StreamSession,
                                ZLinkDispatchMessageKind.Request,
                                ZLinkDispatchErrorReason.StaleTarget,
                                ZLinkDispatchErrorAction.ReplyError,
                                inboundHeader.Name,
                                ActorId: actorId,
                                SourceRid: sourceNodeRid.ToHex(),
                                CorrelationId: inboundHeader.CorrelationId,
                                Exception: staleSequence,
                                StreamSessionId: sourceSessionRid.ToHex()
                            )
                        );
                    await ZLinkActorBoundSessionRelay
                        .ReplyStaleActorAsync(
                            this,
                            actorRef,
                            sourceNodeRid,
                            sourceSessionRid,
                            replyRequestId,
                            replyFlags,
                            replyCapability,
                            inboundHeader,
                            staleSequence,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }
                else if (inboundHeader.Kind == ZlinkStreamMessageKind.Send)
                {
                    if (Flow.Enabled(ZLinkMessageFlowOutcome.Dropped))
                        Flow.Trace(
                            new ZLinkMessageFlowEvent(
                                ZLinkMessageFlowOutcome.Dropped,
                                ZLinkDispatchErrorSurface.StreamSession,
                                ZLinkDispatchMessageKind.Send,
                                inboundHeader.Name,
                                CorrelationId: inboundHeader.CorrelationId,
                                SourceRid: sourceNodeRid.ToHex(),
                                ActorId: actorId,
                                Result: ZLinkMessageFlowResult.Dropped,
                                Reason: ZLinkMessageFlowReason.StaleTarget
                            )
                            {
                                StreamSessionId = sourceSessionRid.ToHex(),
                            }
                        );
                }
                return;
            }
            if (!isSessionDisconnected)
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"session_route_watermark actor={actorId} session={sourceSessionRid} accepted={boundSessionFence.SessionSequence}"
                );
        }
        var parts = new[]
        {
            new ZLinkBackendActorPart(
                actorRef,
                sourceNodeRid,
                sourceSessionRid,
                replyRequestId,
                replyFlags,
                Message.From(header),
                More: true,
                RouteContext: routeContext,
                SourceNodeGeneration: sourceNodeGeneration,
                RequestSource: requestSource,
                ApplicationMetadata: applicationMetadata
            ),
            new ZLinkBackendActorPart(
                actorRef,
                sourceNodeRid,
                sourceSessionRid,
                replyRequestId,
                replyFlags,
                Message.From(body),
                More: false,
                RouteContext: routeContext,
                SourceNodeGeneration: sourceNodeGeneration,
                RequestSource: requestSource,
                ApplicationMetadata: applicationMetadata
            ),
        };
        var batch = ZLinkActorHandoffIngress.CaptureMovingFrames(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            this,
            parts
        );
        if (batch.Count == 0)
        {
            // Handoff owns ingress before ordinary dispatch. In particular,
            // the committed source can follow a frame before the target has
            // received its Store commit response and refreshed local authority.
            return;
        }
        if (
            routeContext.IsDirectRoute
            && (
                targetNode is not IZLinkBackendLocalActorAuthorityReader authorityReader
                || !authorityReader.TryGetLocalActorAuthority(
                    actorRef,
                    out var currentAuthorityOwnerGeneration,
                    out var currentOwnerLeaseGeneration
                )
                || currentAuthorityOwnerGeneration != authorityOwnerGeneration
                || currentOwnerLeaseGeneration != ownerLeaseGeneration
            )
        )
        {
            batch.Dispose();
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' direct relay authority identity is stale."
            );
        }
        await DispatchRemoteFrameAsync(
                batch,
                ResolveSpotNodeMeshName(targetNodeRuntime),
                deadlineUnixMs,
                cancellationToken,
                CurrentOperation
            )
            .ConfigureAwait(false);
    }

    private async Task DispatchRemoteFrameAsync(
        ZLinkSpotActorFrameBatch batch,
        string receiverMeshName,
        ulong deadlineUnixMs,
        CancellationToken cancellationToken,
        ZLinkRuntimeOperationLease? operationAdmission
    )
    {
        using var operationScope = EnterAcceptedOperation(operationAdmission);
        if (deadlineUnixMs == 0)
        {
            await new ZLinkActorInboundPipeline(
                this,
                new ZLinkEntrySpotActorInboundEndpoint(this),
                receiverMeshName
            )
                .DispatchAsync(batch, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        var remaining =
            checked((long)deadlineUnixMs) - DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        if (remaining <= 0)
        {
            batch.Dispose();
            return;
        }
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromMilliseconds(remaining));
        await new ZLinkActorInboundPipeline(
            this,
            new ZLinkEntrySpotActorInboundEndpoint(this),
            receiverMeshName
        )
            .DispatchAsync(batch, deadline.Token)
            .ConfigureAwait(false);
    }

    internal async ValueTask RelayRemoteActorFrameAsync(
        string? meshName,
        ZLinkBackendActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        RoutingId sourceNodeRid,
        RoutingId sourceSessionRid,
        ZLinkBackendActorRouteContext routeContext,
        ulong sourceNodeGeneration,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource,
        ReadOnlyMemory<byte> applicationMetadata,
        byte[] header,
        byte[] body,
        CancellationToken cancellationToken
    )
    {
        var relay =
            PrepareRemoteActorFrame(
                meshName,
                actor,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                sourceNodeRid,
                sourceSessionRid,
                routeContext,
                sourceNodeGeneration,
                requestSource,
                applicationMetadata,
                header,
                body
            )
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actor.ActorId}' relay route is not ready.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        await relay
            .NodeRuntime.SendToNodeAsync(relay.TargetNodeRid, relay.Parts, cancellationToken)
            .EnsureAcceptedAsync("Remote actor session relay")
            .ConfigureAwait(false);
    }

    private RemoteActorFrameSubmission? PrepareRemoteActorFrame(
        string? meshName,
        ZLinkBackendActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        RoutingId sourceNodeRid,
        RoutingId sourceSessionRid,
        ZLinkBackendActorRouteContext routeContext,
        ulong sourceNodeGeneration,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource,
        ReadOnlyMemory<byte> applicationMetadata,
        byte[] header,
        byte[] body
    )
    {
        var nodeRuntime = meshName is null
            ? GetActorClientSpotNodeRuntime()
            : GetMeshNodeRuntime(meshName);
        meshName =
            nodeRuntime.Registration.SpotMeshChannelName ?? nodeRuntime.Registration.SpotNodeName;
        // A locally relayed frame carries no source node rid (the session is
        // on this node); the receiver needs the concrete session node for the
        // reply route, so substitute the local node rid.
        var sessionNodeRid = sourceNodeRid.IsEmpty ? nodeRuntime.Node.RoutingId : sourceNodeRid;
        // A caller-routed frame forwarded to a moved actor carries no session
        // identity; only the reply-route node rid is mandatory. The target's
        // dispatch binds nothing for an identity-less frame.
        if (sessionNodeRid.IsEmpty)
            return null;
        ValidateRemoteActorFrameSource(
            actor.ActorId,
            routeContext,
            sessionNodeRid,
            sourceNodeGeneration,
            requestSource
        );
        var relayStatus = nodeRuntime.Node.MeshStatus();
        if (relayStatus.RoutingId.IsEmpty || relayStatus.LifecycleGeneration == 0)
            return null;
        var relayMessage = new ZLinkRemoteActorFrameRelay(
            actor.ActorId,
            actor.Generation,
            actor.NodeRid.ToHex(),
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration,
            relayStatus.RoutingId.ToHex(),
            relayStatus.LifecycleGeneration,
            sessionNodeRid.ToHex(),
            sourceNodeGeneration,
            sourceSessionRid.ToHex(),
            requestSource?.OwnerId,
            requestSource?.LeaseGeneration ?? 0,
            requestSource is { } source ? source.NodeRid.ToHex() : null,
            requestSource?.NodeGeneration ?? 0,
            routeContext.OperationId.High,
            routeContext.OperationId.Low,
            routeContext.MessageFollowHopCount,
            routeContext.ReplyRequestId,
            routeContext.ReplyFlags,
            routeContext.ReplyCapability,
            routeContext.DeadlineUnixMs,
            applicationMetadata.ToArray(),
            header,
            body
        );
        var envelope = ZLinkClientCallCodec.CreateEnvelope(
            Registration.TimeProvider,
            ZLinkMessageKind.Command,
            meshName,
            ZLinkRemoteActorFrameProtocol.PacketName
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(
            envelope,
            relayMessage,
            typeof(ZLinkRemoteActorFrameRelay),
            Registration.Codecs
        );
        return new RemoteActorFrameSubmission(nodeRuntime, actor.NodeRid, parts);
    }

    private readonly record struct RemoteActorFrameSubmission(
        ZLinkSpotNodeRuntime NodeRuntime,
        RoutingId TargetNodeRid,
        IReadOnlyList<Message> Parts
    );

    internal static void ValidateRemoteActorFrameSource(
        string actorId,
        ZLinkBackendActorRouteContext routeContext,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource
    )
    {
        if (!routeContext.IsDirectRoute)
        {
            if (
                sourceNodeRid.IsEmpty
                || sourceNodeGeneration == 0
                || requestSource is not { } boundSource
                || boundSource.NodeRid != sourceNodeRid
                || boundSource.NodeGeneration != sourceNodeGeneration
                || string.IsNullOrWhiteSpace(boundSource.OwnerId)
                || boundSource.LeaseGeneration == 0
            )
            {
                //  This runs inside a one-way route send handler, so the throw
                //  reaches no caller and the frame simply disappears.
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actorId}' bound-session relay source identity is stale."
                );
            }
            return;
        }

        if (
            sourceNodeRid.IsEmpty
            || sourceNodeGeneration == 0
            || requestSource is not { } source
            || string.IsNullOrWhiteSpace(source.OwnerId)
            || source.LeaseGeneration == 0
            || source.NodeRid != sourceNodeRid
            || source.NodeGeneration != sourceNodeGeneration
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' direct relay request-source identity is stale."
            );
    }

    // 04-session/02-session-actor-binding §5: boundSessionSend(36) reaches this Session
    // owner through its mesh node; the binding lane decides admission. This is the one
    // place that records a record 36 the Session owner does not deliver, and it does so
    // once: a push that matched no binding (no binding, stale generation) and one whose
    // submission failed are both dropped with the flow vocabulary and the call returns
    // normally, so the mesh node reports nothing more. stream_session_id is the session
    // of the entry the push matched (03-message-flow-tracing.en.md:198) and is omitted
    // when nothing matched. A record 36 has no packet name, so PacketName is omitted
    // (03-message-flow-tracing.en.md:196).
    internal async ValueTask AdmitBoundSessionSendAsync(
        RoutingId sourceNodeRid,
        ServiceWireCodec.BoundSessionSend36 record,
        byte[] frame
    )
    {
        var admission = await _actorBoundSessionCoordinator
            .AdmitBoundSessionSendAsync(record, frame)
            .ConfigureAwait(false);
        var actorId = record.Actor.Actor.ActorId.Value;
        if (admission.Failure is { } failure)
            TraceDroppedSessionPush(
                actorId,
                sourceNodeRid,
                admission.SessionRid,
                ZLinkDispatchErrorReporter.ReasonFrom(failure),
                failure
            );
        else if (admission.Kind != ZLinkSessionOutboundAdmissionKind.Immediate)
            TraceDroppedSessionPush(
                actorId,
                sourceNodeRid,
                null,
                ZLinkDispatchErrorReason.StaleTarget,
                null
            );
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"session_push_admission actor={actorId} result={admission.Kind} source_node={sourceNodeRid}"
        );
    }

    private void TraceDroppedSessionPush(
        string actorId,
        RoutingId sourceNodeRid,
        RoutingId? sessionRid,
        ZLinkDispatchErrorReason reason,
        Exception? failure
    )
    {
        if (!Flow.DispatchErrorsEnabled)
            return;
        Flow.TraceDispatchError(
            new ZLinkDispatchFailure(
                ZLinkDispatchErrorSurface.StreamSession,
                ZLinkDispatchMessageKind.Send,
                reason,
                ZLinkDispatchErrorAction.Drop,
                null,
                ActorId: actorId,
                SourceRid: sourceNodeRid.ToHex(),
                Exception: failure,
                StreamSessionId: sessionRid?.ToHex()
            )
        );
    }

    /// <summary>Actor-node submission of a push whose bound session lives on
    /// another node: one boundSessionSend(36) to the Session owner, with the
    /// unreliable flag and channel when the push is `.Unreliable(n)`. One-way
    /// push semantics: the actor's turn never blocks on route admission.</summary>
    private bool RelayRemoteBoundSessionPush(
        string actorId,
        ZLinkActorBoundSession session,
        byte[] frame,
        byte? unreliableChannel
    )
    {
        var push = PrepareRemoteBoundSessionPush(actorId, session, unreliableChannel);
        var submit = push.Node.SendBoundSession(
            push.SessionNodeRid,
            push.Record,
            frame,
            BoundSessionShutdownToken
        );
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"session_push_submit actor={actorId} target_node={push.SessionNodeRid} submit={submit} bytes={frame.Length}"
        );
        return submit == SubmitResult.Ok;
    }

    private async ValueTask<ZLinkOneWaySubmitResult> RelayRemoteBoundSessionPushAsync(
        string actorId,
        ZLinkActorBoundSession session,
        byte[] frame,
        byte? unreliableChannel,
        CancellationToken cancellationToken
    )
    {
        var push = PrepareRemoteBoundSessionPush(actorId, session, unreliableChannel);
        try
        {
            await push
                .Node.SendBoundSessionAsync(
                    push.SessionNodeRid,
                    push.Record,
                    frame,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        catch (ZlinkSubmitException failure)
        {
            return ZLinkSubmitFailureMapper.ToOneWayResult(failure, "Direct MeshNode send");
        }
        catch (ObjectDisposedException)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
    }

    private RemoteBoundSessionPushSubmission PrepareRemoteBoundSessionPush(
        string actorId,
        ZLinkActorBoundSession session,
        byte? unreliableChannel
    )
    {
        // 04-session/02-session-actor-binding §3 item 3: the registered binding
        // is the only send condition; the Session owner judges currency.
        var node = GetMeshNodeRuntime(session.MeshName.Value).Node;
        if (node is not IZLinkBackendBoundSessionSend sender)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' session route transport is unavailable."
            );
        var sessionNodeRid =
            session.SessionNodeRid
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{actorId}' session route has no owner node."
            );
        var record = new ServiceWireCodec.BoundSessionSend36(
            unreliableChannel is null ? (byte)0 : (byte)ServiceWireConstants.Flag.Unreliable,
            new ServiceWireCodec.ActorRouteFence(
                new(new(actorId), new(session.ObjectGeneration)),
                new(node.RoutingId),
                new(session.TargetNodeGeneration),
                new(session.AuthorityOwnerGeneration),
                new(session.OwnerLeaseGeneration)
            ),
            new(session.BindingGeneration),
            unreliableChannel is { } channel ? new(channel) : null,
            default
        );
        return new RemoteBoundSessionPushSubmission(sender, sessionNodeRid, record);
    }

    private readonly record struct RemoteBoundSessionPushSubmission(
        IZLinkBackendBoundSessionSend Node,
        RoutingId SessionNodeRid,
        ServiceWireCodec.BoundSessionSend36 Record
    );

    internal ValueTask<ZLinkSessionContext?> GetSessionActorContextAsync(
        string actorId,
        string bindingToken
    ) => _actorBoundSessionCoordinator.GetSessionActorContextAsync(actorId, bindingToken);

    internal ValueTask<ZLinkSessionBindingRoute?> GetSessionActorRouteAsync(
        ZLinkSessionActor actorRef
    ) => _actorBoundSessionCoordinator.GetSessionRouteAsync(actorRef);

    internal bool TryGetSessionActorContext(
        string actorId,
        string bindingToken,
        out ZLinkSessionContext context
    )
    {
        var found = _actorBoundSessionCoordinator.GetSessionActorContext(actorId, bindingToken);
        context = found!;
        return found is not null;
    }

    internal ValueTask<ZLinkSessionBindingEntry?> GetSessionActorBindingAsync(
        string actorId,
        string bindingToken
    ) => _actorBoundSessionCoordinator.GetSessionBindingAsync(actorId, bindingToken);

    internal bool TryGetSessionActorBinding(
        string actorId,
        string bindingToken,
        out ZLinkSessionBindingEntry entry
    )
    {
        var found = _actorBoundSessionCoordinator.GetSessionBinding(actorId, bindingToken);
        entry = found!;
        return found is not null;
    }

    internal bool TryGetSessionActorBinding(
        string actorId,
        ZLinkSessionContext context,
        out ZLinkSessionBindingEntry entry
    )
    {
        var found = _actorBoundSessionCoordinator.GetSessionBindingForSession(actorId, context);
        entry = found!;
        return found is not null;
    }

    internal Task SubmitStreamReplyAsync(
        ZLinkSessionContext context,
        ZlinkStreamHeader header,
        Func<ZlinkStreamHeader, Task> submit
    ) => _actorBoundSessionCoordinator.SubmitStreamReplyAsync(context, header, submit);

    internal IReadOnlyCollection<IZLinkSessionActor> SnapshotSessionActors(
        ZLinkSessionContext context
    ) => _actorBoundSessionCoordinator.SnapshotSessionActors(context);

    internal ZLinkSessionActor? FindSessionActor(ZLinkSessionContext context, string actorId) =>
        _actorBoundSessionCoordinator.FindSessionActor(context, actorId);

    internal ZLinkActorBoundSession? BindActorSession(
        string actorId,
        RoutingId? sessionNodeRid,
        RoutingId sessionRid,
        string bindingToken,
        ulong bindingGeneration = 1,
        ulong objectGeneration = 0,
        ulong authorityOwnerGeneration = 0,
        string meshName = "",
        ulong targetNodeGeneration = 1,
        ulong ownerLeaseGeneration = 0,
        ulong sessionOwnerNodeGeneration = 1,
        ulong acceptedHighWater = 0,
        string sessionOwnerId = "",
        ulong sessionOwnerLeaseGeneration = 0
    )
    {
        return _actorBoundSessionCoordinator.BindActorSession(
            actorId,
            sessionNodeRid,
            sessionRid,
            bindingToken,
            bindingGeneration,
            objectGeneration,
            authorityOwnerGeneration,
            meshName,
            targetNodeGeneration,
            ownerLeaseGeneration,
            sessionOwnerNodeGeneration,
            acceptedHighWater,
            sessionOwnerId,
            sessionOwnerLeaseGeneration
        );
    }

    internal void TombstoneSessionActorBinding(
        string actorId,
        RoutingId sessionRid,
        string bindingToken,
        ulong bindingGeneration,
        ulong sessionOwnerNodeGeneration,
        ZLinkSessionBindingRoute actorRoute
    )
    {
        _actorBoundSessionCoordinator.TombstoneSessionActorBinding(
            actorId,
            sessionRid,
            bindingToken,
            bindingGeneration,
            sessionOwnerNodeGeneration,
            actorRoute
        );
    }

    internal void UnbindActorSession(string actorId, string bindingToken)
    {
        _actorBoundSessionCoordinator.UnbindActorSession(actorId, bindingToken);
    }

    internal void RetireMigratedActorSession(string actorId, string bindingToken)
    {
        _actorBoundSessionCoordinator.RetireMigratedActorSession(actorId, bindingToken);
    }

    internal ValueTask FinalizeMigratedActorSourceAsync(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef sourceActor
    )
    {
        return _actorSessionManager.FinalizeMigratedSourceAsync(state, sourceActor);
    }

    internal void RemoveActorSessionBinding(string actorId, string bindingToken)
    {
        _actorBoundSessionCoordinator.RemoveActorSessionBinding(actorId, bindingToken);
    }

    internal void CleanupActorSessionsForSession(RoutingId sessionRid)
    {
        _actorBoundSessionCoordinator.CleanupActorSessionsForSession(sessionRid);
    }

    internal bool TryGetActorBoundSession(string actorId, out ZLinkActorBoundSession session)
    {
        return _actorBoundSessionCoordinator.TryGetActorBoundSession(actorId, out session);
    }

    internal bool TryGetActorBoundSessionForOutbound(
        string actorId,
        out ZLinkActorBoundSession session
    )
    {
        return GetOrCreateActorState(actorId).TryGetBoundSessionForOutbound(out session);
    }

    private bool TryGetActorStagedSessionRoute(
        string actorId,
        out ZLinkRemoteActorBoundSessionRoute route
    )
    {
        return GetOrCreateActorState(actorId).TryGetAnyStagedRelocationSessionRoute(out route);
    }

    internal async ValueTask ResetActorRuntimeGenerationAsync(
        CancellationToken cancellationToken = default,
        Action<Exception>? detachedCleanupFailure = null,
        Func<Task, ValueTask>? join = null
    )
    {
        var failures = new List<Exception>();
        await CaptureAsync(() =>
                _standaloneActorRelocationRuntime.SealAndDrainTargetAttemptsAsync(cancellationToken)
            )
            .ConfigureAwait(false);
        if (failures.Count != 0)
        {
            ThrowCleanupFailures(failures);
            return;
        }
        await CaptureAsync(() =>
                _actorSessionManager.ResetGenerationAsync(
                    cancellationToken,
                    detachedCleanupFailure,
                    join
                )
            )
            .ConfigureAwait(false);
        _standaloneActorRelocationRuntime.CompleteTargetGenerationReset();
        using var cleanupDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await CaptureAsync(() =>
                _actorHandoffAdmissions.ResetGenerationAsync(cleanupDeadline.Token)
            )
            .ConfigureAwait(false);
        await CaptureAsync(_actorSessionManager.ResetBoundSessionGenerationAsync)
            .ConfigureAwait(false);
        Capture(_actorBoundSessionCoordinator.ResetGeneration);
        ThrowCleanupFailures(failures);
        return;

        async ValueTask CaptureAsync(Func<ValueTask> cleanup)
        {
            try
            {
                await cleanup().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                failures.Add(exception);
            }
        }

        void Capture(Action cleanup)
        {
            try
            {
                cleanup();
            }
            catch (Exception exception)
            {
                failures.Add(exception);
            }
        }
    }

    internal async ValueTask<ZLinkOneWaySubmitResult> SendActorBoundSessionIfCurrentAsync(
        string actorId,
        string expectedBindingToken,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        byte? unreliableChannel = null,
        bool selectedLocalBinding = false
    )
    {
        var result = await _actorBoundSessionCoordinator
            .SendIfBoundToAsync(
                actorId,
                expectedBindingToken,
                parts,
                cancellationToken,
                unreliableChannel,
                selectedLocalBinding
            )
            .ConfigureAwait(false);
        // A route can disappear before mesh lookup or while the native submit is
        // pending. The Stopping publication precedes cancellation of pending sends.
        return
            result.Status
                is ZLinkOneWaySubmitStatus.RouteNotConnected
                    or ZLinkOneWaySubmitStatus.TargetNotFound
            && IsBoundSessionShutdownRequested
            ? new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown)
            : result;
    }

    internal async ValueTask ReplyActorNoBindAsync(
        ZLinkBackendActorRef actor,
        RoutingId sourceNodeRid,
        RoutingId sourceSessionRid,
        ulong requestId,
        uint flags,
        string? replyCapability,
        IReadOnlyList<Message> parts
    )
    {
        var nodeRuntime = actor.NodeRid.IsEmpty
            ? GetActorClientSpotNodeRuntime()
            : GetSpotNodeRuntime(actor.NodeRid);
        var replyDeadlineUnixMs = 0UL;
        var preservedReplyNodeRid = default(RoutingId);
        var capabilityResolved =
            !string.IsNullOrWhiteSpace(replyCapability)
            && _actorMessageFollower.TryResolveReplyRoute(
                replyCapability,
                out preservedReplyNodeRid,
                out replyDeadlineUnixMs
            );
        var replyNodeRid = capabilityResolved ? preservedReplyNodeRid : sourceNodeRid;
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_reply_route actor={actor.ActorId} request_id={requestId} actor_node={nodeRuntime.Node.RoutingId} reply_node={replyNodeRid} source_node={sourceNodeRid} capability_resolved={capabilityResolved}"
        );

        if (!replyNodeRid.IsEmpty && !replyNodeRid.Equals(nodeRuntime.Node.RoutingId))
        {
            if (string.IsNullOrWhiteSpace(replyCapability))
            {
                ZLinkMessageParts.DisposeAll(parts);
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Remote Actor reply did not preserve its reply capability."
                );
            }
            var frameLength = parts.Sum(static part => checked((int)part.Size));
            var frame = new byte[frameLength];
            var offset = 0;
            foreach (var part in parts)
            {
                part.AsReadOnlySpan().CopyTo(frame.AsSpan(offset));
                offset += checked((int)part.Size);
            }

            var meshName =
                nodeRuntime.Registration.SpotMeshChannelName
                ?? nodeRuntime.Registration.SpotNodeName;
            var relay = new ZLinkRemoteActorReplyRelay(
                actor.ActorId,
                requestId,
                flags,
                replyCapability,
                nodeRuntime.Node.RoutingId.ToHex(),
                frame
            );
            var envelope = ZLinkClientCallCodec.CreateEnvelope(
                Registration.TimeProvider,
                ZLinkMessageKind.Command,
                meshName,
                ZLinkRemoteActorReplyProtocol.PacketName
            );
            var relayParts = ZLinkEnvelopeCodec.EncodeParts(
                envelope,
                relay,
                typeof(ZLinkRemoteActorReplyRelay),
                Registration.Codecs
            );
            try
            {
                var timeout = RemainingReplyTime(
                    replyDeadlineUnixMs,
                    Registration.DefaultRequestTimeout
                );
                if (timeout <= TimeSpan.Zero)
                    return;
                using var admissionDeadline = CancellationTokenSource.CreateLinkedTokenSource(
                    ShutdownToken
                );
                admissionDeadline.CancelAfter(timeout);
                // Encoding and admission-token setup can consume the last
                // slice of a reply deadline. Recheck at the submit boundary
                // so a stale relay never reaches the node transport.
                if (
                    RemainingReplyTime(replyDeadlineUnixMs, Registration.DefaultRequestTimeout)
                    <= TimeSpan.Zero
                )
                    return;
                try
                {
                    await nodeRuntime
                        .Node.SendToNodeAsync(
                            replyNodeRid,
                            relayParts,
                            SendFlags.None,
                            admissionDeadline.Token
                        )
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException exception)
                    when (admissionDeadline.IsCancellationRequested
                        && !ShutdownToken.IsCancellationRequested
                    )
                {
                    throw new InvalidOperationException(
                        $"Actor reply relay to node '{replyNodeRid}' was not admitted.",
                        exception
                    );
                }
                catch (ZlinkSubmitException exception)
                {
                    throw new InvalidOperationException(
                        $"Actor reply relay to node '{replyNodeRid}' was not admitted. "
                            + $"Last submit result: {exception.Result}.",
                        exception
                    );
                }
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"actor_reply_relay_submitted actor={actor.ActorId} request_id={requestId} target_node={replyNodeRid} attempts=1"
                );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(relayParts);
                ZLinkMessageParts.DisposeAll(parts);
            }
            return;
        }

        if (!string.IsNullOrWhiteSpace(replyCapability))
        {
            if (
                await _actorMessageFollower
                    .TryCompleteLocalDirectReplyAsync(
                        actor.ActorId,
                        requestId,
                        flags,
                        replyCapability,
                        parts,
                        ShutdownToken
                    )
                    .ConfigureAwait(false)
            )
                return;
            if (
                _actorMessageFollower.TryResolveReplyRoute(
                    replyCapability,
                    out var savedReplyNode,
                    out _
                )
                && savedReplyNode == actor.NodeRid
            )
            {
                ZLinkMessageParts.DisposeAll(parts);
                return;
            }
        }

        if (
            _actorBoundSessionCoordinator.ReplyNoBind(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                requestId,
                flags,
                parts
            )
        )
            return;

        ZLinkMessageParts.DisposeAll(parts);
    }

    private static TimeSpan RemainingReplyTime(ulong deadlineUnixMs, TimeSpan fallback)
    {
        if (deadlineUnixMs is 0 or > long.MaxValue)
            return fallback;
        var remaining = checked(
            (long)deadlineUnixMs - DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        );
        return remaining <= 0 ? TimeSpan.Zero : TimeSpan.FromMilliseconds(remaining);
    }

    internal async ValueTask DeliverRemoteActorReplyAsync(
        string actorId,
        ulong requestId,
        uint flags,
        string replyCapability,
        RoutingId sourceNodeRid,
        RoutingId responderNodeRid,
        byte[] frame,
        CancellationToken cancellationToken
    )
    {
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"remote_actor_reply_received actor={actorId} request_id={requestId} source_node={sourceNodeRid} responder_node={responderNodeRid} flags={flags} capability={!string.IsNullOrWhiteSpace(replyCapability)}"
        );
        if (
            await _actorMessageFollower
                .TryCompleteDirectReplyAsync(
                    actorId,
                    requestId,
                    flags,
                    replyCapability,
                    sourceNodeRid,
                    responderNodeRid,
                    frame,
                    cancellationToken
                )
                .ConfigureAwait(false)
        )
            return;
        var remoteClaim = _actorBoundSessionCoordinator.TryClaimRemoteSessionReply(
            actorId,
            requestId,
            flags,
            replyCapability,
            sourceNodeRid,
            responderNodeRid
        );
        if (!remoteClaim.Claimed)
            return;
        var claim = remoteClaim.Claim!;

        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"remote_actor_reply_claimed actor={actorId} request_id={requestId}"
        );

        var deadline = Stopwatch.GetElapsedTime(0) + Registration.DefaultRequestTimeout;
        using (claim)
        {
            while (true)
            {
                var delivery = claim.Deliver(frame);
                var retryable =
                    delivery
                    is ZLinkActorBoundSessionCoordinator.RemotePushDelivery.Backpressured
                        or ZLinkActorBoundSessionCoordinator.RemotePushDelivery.NoBinding;
                if (!retryable || Stopwatch.GetElapsedTime(0) >= deadline)
                    return;
                await Task.Delay(TimeSpan.FromMilliseconds(10), cancellationToken)
                    .ConfigureAwait(false);
            }
        }
    }

    internal ValueTask<bool> ForwardActorBoundSessionPartAsync(
        string meshName,
        ZLinkBackendActorRef actorRef,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        RoutingId sourceNodeRid,
        RoutingId sourceSessionRid,
        Message message,
        bool hasMore,
        ZLinkBackendActorRouteContext routeContext = default,
        ulong sourceNodeGeneration = 0,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource = null,
        ReadOnlyMemory<byte> applicationMetadata = default,
        CancellationToken cancellationToken = default
    )
    {
        return _actorBoundSessionCoordinator.ForwardPartAsync(
            actorRef,
            sourceNodeRid,
            sourceSessionRid,
            message,
            hasMore,
            meshName,
            GetMeshNodeRuntime(meshName).Node,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration,
            routeContext,
            sourceNodeGeneration,
            requestSource,
            applicationMetadata,
            cancellationToken
        );
    }

    internal ValueTask CloseSessionBindingAsync(
        ZLinkServiceWireCodec.RequestSourceFence? sessionOwner,
        ServiceWireCodec.BoundSessionClose54 request,
        CancellationToken cancellationToken
    ) =>
        _actorBoundSessionCoordinator.CloseSessionBindingAsync(
            sessionOwner,
            request,
            cancellationToken
        );

    internal ValueTask CloseActorBoundSessionAsync(
        string actorId,
        ZLinkActorBoundSession session,
        CancellationToken cancellationToken
    )
    {
        return _actorBoundSessionCoordinator.CloseAsync(actorId, session, cancellationToken);
    }
}

internal readonly record struct ZLinkRelocationTargetSelection(
    ZLinkFrameworkRelocationMode Mode,
    long ApplicationVersion
)
{
    internal bool Matches(ZLinkMeshNodeDescriptor descriptor) =>
        Matches(descriptor.ApplicationVersion);

    internal bool Matches(long applicationVersion) => applicationVersion == ApplicationVersion;
}
