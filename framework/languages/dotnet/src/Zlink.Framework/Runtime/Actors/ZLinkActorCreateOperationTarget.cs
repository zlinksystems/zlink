// SPDX-License-Identifier: Elastic-2.0

using System.Runtime.ExceptionServices;
using Google.Protobuf;
using Zlink.Framework.Internal;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal sealed class ZLinkActorOperationTarget(
    IZLinkLocationRepository authorityStore,
    ZLinkFrameworkRuntime runtime,
    IZLinkBackendSpotNode node,
    string meshName,
    ZLinkSpotNodeRegistration registration,
    ZLinkCodecRegistryBuilder codecs,
    ZLinkLocationLifecycle? locationLifecycle = null
) : IActorCreateOperationTarget, IActorDestroyOperationTarget
{
    private readonly ZLinkTargetReservationTracker _reservations = new(
        authorityStore,
        () => locationLifecycle?.IsOwnerAdmissionOpen ?? runtime.IsAcceptingApplicationWork
    );

    internal void OnOwnerLeaseRenewed(ZLinkOwnerLeaseRenewal _)
    {
        if (!_reservations.HasUnsettled)
            return;
        runtime.TryRunDetached(
            "actor-reservation-release",
            _ =>
                _reservations.SettleUnsettledAsync(() =>
                    locationLifecycle is not null
                        ? locationLifecycle.TryGetLiveOwnerToken(out var token)
                            ? token
                            : null
                        : null
                )
        );
    }

    public ValueTask<ActorCreateOperationTerminal> CreateAsync(
        ActorCreateOperation operation,
        CancellationToken cancellationToken
    ) => CreateAsync(operation, cancellationToken, replyAdmissionLease: null);

    public async ValueTask<ActorCreateOperationTerminal> CreateAsync(
        ActorCreateOperation operation,
        CancellationToken cancellationToken,
        ZLinkDrainAdmissionGate.ActorAdmissionLease? replyAdmissionLease
    )
    {
        return await CreateCoreAsync(
                operation,
                acceptedCreationTerm: null,
                replyAdmissionLease: replyAdmissionLease,
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask<ActorCreateOperationTerminal> CreateAcceptedAsync(
        ActorCreateOperation operation,
        long creationTerm,
        CancellationToken cancellationToken
    )
    {
        return await CreateCoreAsync(
                operation,
                acceptedCreationTerm: creationTerm,
                replyAdmissionLease: null,
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<ActorCreateOperationTerminal> CreateCoreAsync(
        ActorCreateOperation operation,
        long? acceptedCreationTerm,
        ZLinkDrainAdmissionGate.ActorAdmissionLease? replyAdmissionLease,
        CancellationToken cancellationToken
    )
    {
        var operationId = new ZLinkCreationOperationId(
            operation.SourceNodeRid,
            operation.SourceNodeGeneration,
            operation.OperationId.High,
            operation.OperationId.Low
        );
        cancellationToken.ThrowIfCancellationRequested();

        // Location runtime §7: target verifies admission, type, Entry Spot acceptance, and host
        // run generation before creating a reservation; any failure before reserving answers
        // Unavailable/routeNotConnected so the source excludes this host run generation.
        var nodeStatus = node.MeshStatus();
        if (
            nodeStatus.LifecycleGeneration != operation.TargetNodeGeneration
            || operation.TargetNodeRid != node.RoutingId
            || !runtime.IsAcceptingApplicationWork
            || (
                acceptedCreationTerm is null && locationLifecycle is { IsOwnerAdmissionOpen: false }
            )
            || !registration.ActorFactories.ContainsKey(operation.StableType)
            || !registration.EntryAcceptsActor(operation.StableType)
        )
            throw RouteNotConnected(
                operation.ActorId,
                $"Host cannot create Actor '{operation.ActorId}' of type '{operation.StableType}'."
            );

        long creationTerm;
        if (acceptedCreationTerm is { } accepted)
            creationTerm = accepted;
        else if (locationLifecycle is not null)
        {
            try
            {
                creationTerm = locationLifecycle.CaptureOwnerExecutionTerm();
            }
            catch (ZLinkFrameworkException)
            {
                throw RouteNotConnected(
                    operation.ActorId,
                    $"Host owner admission is closed for Actor '{operation.ActorId}'."
                );
            }
        }
        else
            creationTerm = runtime.CurrentLocationExecutionTerm;
        var createdAttempt = runtime.CurrentLocationAttemptNumber;

        var drainAdmission = replyAdmissionLease?.Retain();
        if (
            drainAdmission is null
            && !runtime.DrainAdmission.TryEnterActorAdmission(out drainAdmission)
        )
            throw RouteNotConnected(
                operation.ActorId,
                $"Host is closing admission and cannot create Actor '{operation.ActorId}'."
            );
        ZLinkDrainAdmissionGate.ActorAdmissionLease? drainAdmissionLease = drainAdmission;
        try
        {
            return await CreateAdmittedAsync(
                    operation,
                    operationId,
                    nodeStatus,
                    creationTerm,
                    createdAttempt,
                    acceptedCreationTerm is not null,
                    drainAdmissionLease,
                    clearDrainLease: () => drainAdmissionLease = null,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            drainAdmissionLease?.Dispose();
        }
    }

    private async ValueTask<ActorCreateOperationTerminal> CreateAdmittedAsync(
        ActorCreateOperation operation,
        ZLinkCreationOperationId operationId,
        MeshNodeStatus nodeStatus,
        long creationTerm,
        long createdAttempt,
        bool isAcceptedLocalCreation,
        ZLinkDrainAdmissionGate.ActorAdmissionLease drainAdmissionLease,
        Action clearDrainLease,
        CancellationToken cancellationToken
    )
    {
        ZLinkLocationOwnerToken owner;
        if (locationLifecycle is not null)
        {
            try
            {
                await locationLifecycle
                    .WaitForExecutionTermAsync(creationTerm, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ZLinkFrameworkException) when (!isAcceptedLocalCreation)
            {
                throw RouteNotConnected(
                    operation.ActorId,
                    $"Host owner admission closed before reserving Actor '{operation.ActorId}'."
                );
            }
            if (!locationLifecycle.TryGetLiveOwnerToken(out owner))
                throw RouteNotConnected(
                    operation.ActorId,
                    $"Host owner lease is not active for Actor '{operation.ActorId}'."
                );
        }
        else
            throw RouteNotConnected(
                operation.ActorId,
                $"Location lifecycle is unavailable for Actor '{operation.ActorId}'."
            );

        var meshNodeRuntime = runtime.GetMeshNodeRuntime(meshName);
        var entrySpotId =
            meshNodeRuntime.EntrySpotId is { Length: > 0 } entryId ? entryId
            : registration.EntrySpotId is { Length: > 0 } configuredEntryId ? configuredEntryId
            : runtime.Services.GetService(typeof(ZLinkLocationRuntime)) is not null
                ? throw RouteNotConnected(
                    operation.ActorId,
                    $"Entry Spot is not ready for Actor '{operation.ActorId}'."
                )
            : string.Empty;

        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(operation.ActorId);
        var creatingAuthority = new ZLinkActorAuthorityPayload(
            ZLinkActorAuthorityState.Creating,
            operation.StableType,
            operation.ActorId,
            entrySpotId,
            operation.TargetNodeGeneration,
            ZLinkSpotKind.Entry,
            owner.OwnerId,
            checked((ulong)owner.LeaseGeneration),
            meshName,
            node.RoutingId,
            operation.TargetNodeGeneration
        );
        var reserveRequest = new ZLinkObjectReservationRequest(
            ZLinkPlacementObjectKind.Actor,
            key,
            operation.StableType,
            ReadOnlyMemory<byte>.Empty,
            new ZLinkMeshNodeDescriptorKey(meshName, node.RoutingId),
            operation.TargetNodeGeneration,
            owner,
            ZLinkActorAuthorityPayloadCodec.Encode(creatingAuthority),
            new ZLinkCapacityVector(1, 0, null)
        )
        {
            OperationId = operationId,
        };

        bool IsTargetLive() =>
            locationLifecycle.TryGetLiveOwnerToken(out var liveOwner)
            && liveOwner == owner
            && node.MeshStatus().LifecycleGeneration == operation.TargetNodeGeneration;

        var reserveOutcome = await ZLinkTargetReservation
            .ReserveAsync(
                authorityStore,
                _reservations,
                reserveRequest,
                IsTargetLive,
                cancellationToken
            )
            .ConfigureAwait(false);
        switch (reserveOutcome.Kind)
        {
            case ZLinkTargetReservation.ReserveOutcomeKind.TerminalFound:
                return DecodeTerminal(reserveOutcome.Terminal!, operation.ActorId);
            case ZLinkTargetReservation.ReserveOutcomeKind.CapacityExhausted:
                throw RouteNotConnected(
                    operation.ActorId,
                    $"Actor '{operation.ActorId}' placement capacity is exhausted."
                );
            case ZLinkTargetReservation.ReserveOutcomeKind.NotOwnReservation:
                throw CreationStale(
                    operation.ActorId,
                    "Another authority record or reservation exists."
                );
            case ZLinkTargetReservation.ReserveOutcomeKind.TypeMismatch:
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.TypeMismatch,
                    $"Actor '{operation.ActorId}' is not registered as '{operation.StableType}'."
                );
            case ZLinkTargetReservation.ReserveOutcomeKind.GenerationExhausted:
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InternalFailure,
                    $"Actor '{operation.ActorId}' generation counter is exhausted."
                );
            case ZLinkTargetReservation.ReserveOutcomeKind.Reserved:
                break;
            default:
                throw CreationStale(operation.ActorId, "Actor creation reservation failed.");
        }

        var reservation = reserveOutcome.Reservation!;
        var published = new ActorRef(
            operation.ActorId,
            reservation.ObjectGeneration,
            meshName,
            node.RoutingId
        );

        using var requestPayload = Message.From(operation.Payload.Span);
        var request = ZLinkMessage.FromEnvelopePayload(
            operation.ContentType,
            requestPayload,
            codecs
        );

        // Actor creation holds one activation admission from here until Ready commit, rejection,
        // or failure (MeshNode §5.1).
        ZLinkActivationConcurrencyAdmission.Lease? admission = null;
        try
        {
            CreateActorResult prepared;
            ZLinkActorRuntimeState? reserved = null;
            try
            {
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"actor_create_prepare_start actor={operation.ActorId} target={node.RoutingId} generation={reservation.ObjectGeneration} authority_generation={reservation.AuthorityOwnerGeneration}"
                );
                cancellationToken.ThrowIfCancellationRequested();
                if (locationLifecycle is not null)
                    await locationLifecycle
                        .WaitForExecutionTermAsync(creationTerm, cancellationToken)
                        .ConfigureAwait(false);
                ThrowIfDeadlineElapsed(operation, "local activation");
                admission = runtime
                    .GetMeshNodeRuntime(meshName)
                    .ActivationAdmission.Acquire("ACTOR '" + operation.ActorId + "'");
                prepared = await runtime
                    .PrepareReservedActorAsync(
                        operation.ActorId,
                        operation.StableType,
                        request,
                        reservation.ObjectGeneration,
                        reservation.AuthorityOwnerGeneration,
                        cancellationToken,
                        creationTerm,
                        createdAttempt
                    )
                    .ConfigureAwait(false);
                if (prepared.Response is not { Accepted: false })
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (locationLifecycle is not null)
                        await locationLifecycle
                            .WaitForExecutionTermAsync(creationTerm, cancellationToken)
                            .ConfigureAwait(false);
                    reserved = runtime.RequireReservedActor(published);
                }
            }
            catch (Exception exception)
            {
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"actor_create_prepare_failed actor={operation.ActorId} target={node.RoutingId} exception={exception.GetType().Name} message={exception.Message}"
                );
                if (admission is not null)
                {
                    try
                    {
                        await runtime
                            .DiscardReservedActorAsync(
                                operation.ActorId,
                                reservation.ObjectGeneration
                            )
                            .ConfigureAwait(false);
                    }
                    catch (Exception cleanupFailure)
                    {
                        ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"actor_create_discard_failed actor={operation.ActorId} exception={cleanupFailure.GetType().Name} message={cleanupFailure.Message}"
                        );
                    }
                }
                if (
                    ZLinkCreationApplicationException.IsPrimary(exception)
                    && !cancellationToken.IsCancellationRequested
                )
                    return await FailAsync(
                            operation,
                            operationId,
                            reservation,
                            IsTargetLive,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                await AbortReservationAsync(
                        operation.ActorId,
                        reservation,
                        operationId,
                        IsTargetLive,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                throw;
            }

            if (prepared.Response is { Accepted: false } rejected)
            {
                try
                {
                    await runtime
                        .DiscardReservedActorAsync(operation.ActorId, reservation.ObjectGeneration)
                        .ConfigureAwait(false);
                }
                catch (Exception cleanupFailure)
                {
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"actor_create_rejected_discard_failed actor={operation.ActorId} exception={cleanupFailure.GetType().Name} message={cleanupFailure.Message}"
                    );
                }
                ActorCreateOperationTerminal rejectedTerminal;
                try
                {
                    rejectedTerminal = new ActorCreateOperationTerminal(
                        RequestResult.Ok,
                        Pb.FrameworkErrorCode.Unspecified,
                        new ActorCreateCompletion(ActorCreateResult.Rejected, published),
                        EncodeReply(rejected.Reply)
                    );
                }
                catch (Exception)
                {
                    return await FailAsync(
                            operation,
                            operationId,
                            reservation,
                            IsTargetLive,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }
                return await CompleteAsync(
                        operation,
                        operationId,
                        reservation,
                        rejectedTerminal,
                        IsTargetLive,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            var readyAuthority = creatingAuthority with
            {
                State = ZLinkActorAuthorityState.Ready,
                OwnerId = owner.OwnerId,
                OwnerLeaseGeneration = checked((ulong)owner.LeaseGeneration),
                MeshName = meshName,
                NodeRid = node.RoutingId,
                NodeGeneration = operation.TargetNodeGeneration,
            };
            var readyPayload = ZLinkActorAuthorityPayloadCodec.Encode(readyAuthority);
            var readySnapshot = new ZLinkAuthoritySnapshot(
                reservation.StoreVersion,
                readyPayload,
                reservation.ObjectGeneration,
                reservation.AuthorityOwnerGeneration,
                owner.OwnerId,
                owner.LeaseGeneration,
                new ZLinkPlacementAllocation(
                    ZLinkPlacementAllocationState.Active,
                    ZLinkPlacementObjectKind.Actor,
                    operation.StableType,
                    reservation.TargetDescriptor,
                    reservation.TargetNodeLifecycleGeneration,
                    new ZLinkCapacityVector(1, 0, null)
                ),
                null,
                DateTimeOffset.UtcNow
            );
            var ready = new ReadyActor(
                reserved!,
                readyAuthority,
                readySnapshot,
                published,
                admission!
            );
            // The outcome of the commit ends the activation and drain admission.
            admission = null;
            clearDrainLease();
            return await CommitReadyAsync(
                    operation,
                    operationId,
                    reservation,
                    ready,
                    prepared.Response?.Reply,
                    drainAdmissionLease,
                    IsTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            admission?.Release();
        }
    }

    private void ThrowIfDeadlineElapsed(ActorCreateOperation operation, string phase)
    {
        if (
            runtime.Registration.CreationDeadlineTimeProvider.GetUtcNow().ToUnixTimeMilliseconds()
            >= checked((long)operation.DeadlineUnixMs)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                $"Actor '{operation.ActorId}' creation deadline elapsed before {phase}.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
    }

    private async ValueTask<ActorCreateOperationTerminal> CommitReadyAsync(
        ActorCreateOperation operation,
        ZLinkCreationOperationId operationId,
        ZLinkObjectReservation reservation,
        ReadyActor ready,
        ZLinkMessage? reply,
        ZLinkDrainAdmissionGate.ActorAdmissionLease drainAdmissionLease,
        Func<bool> isTargetLive,
        CancellationToken cancellationToken
    )
    {
        var concluded = 0;
        ActorCreateOperationTerminal terminal;
        ZLinkCreationTerminalPublication publication;
        try
        {
            terminal = new ActorCreateOperationTerminal(
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorCreateCompletion(ActorCreateResult.Created, ready.Actor),
                EncodeReply(reply)
            );
            publication = Publication(operation, operationId, terminal);
            if (publication.TerminalEnvelope.Length > ZLinkLocationStoreLimits.MaximumValueBytes)
                throw new ArgumentException(
                    "The creation terminal exceeds the Location Store value limit."
                );
        }
        catch (Exception)
        {
            await ConcludeAsync(null).ConfigureAwait(false);
            return await FailAsync(
                    operation,
                    operationId,
                    reservation,
                    isTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        try
        {
            await runtime
                .TrackReservedActorAsync(ready.State, ready.Snapshot, ready.Authority)
                .ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            ThrowIfDeadlineElapsed(operation, "Ready commit");
        }
        catch
        {
            await ConcludeAsync(null).ConfigureAwait(false);
            await AbortReservationAsync(
                    operation.ActorId,
                    reservation,
                    operationId,
                    isTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
            throw;
        }
        if (
            runtime.CheckLocationExecutionTerm(ready.State.ExecutionTerm)
            != ZLinkObjectExecutionStatus.Allowed
        )
        {
            await ConcludeAsync(null).ConfigureAwait(false);
            await AbortReservationAsync(
                    operation.ActorId,
                    reservation,
                    operationId,
                    isTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                $"Actor '{operation.ActorId}' execution right changed before Ready write."
            );
        }

        ZLinkTargetReservation.SettleOutcome settled;
        try
        {
            settled = await ZLinkTargetReservation
                .SettleDetachedForCallerAsync(
                    runtime,
                    authorityStore,
                    reservation,
                    operationId,
                    isTargetLive,
                    (current, token) =>
                        authorityStore.CompleteCreationAsync(
                            current,
                            new ZLinkObjectCreationCompletion.Created(
                                ready.Snapshot.Payload,
                                publication
                            ),
                            token
                        ),
                    static result => result is ZLinkObjectCreationCompleteResult.Created,
                    static result =>
                        result is ZLinkObjectCreationCompleteResult.AlreadyCompleted existing
                            ? existing.Terminal
                            : null,
                    static result =>
                        result is ZLinkObjectCreationCompleteResult.Created created
                            ? created.Snapshot
                            : null,
                    outcome => ConcludeAsync(outcome?.Committed),
                    cancellationToken,
                    expectActiveOnApply: true
                )
                .ConfigureAwait(false);
        }
        catch (ArgumentException)
        {
            await ConcludeAsync(null).ConfigureAwait(false);
            return await FailAsync(
                    operation,
                    operationId,
                    reservation,
                    isTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
            when (error is not OperationCanceledException
                && error is not ZLinkTargetReservation.OutcomeUnconfirmedException
                && error is not ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DataLost }
            )
        {
            await ConcludeAsync(null).ConfigureAwait(false);
            await TryAbortReservationAsync(
                    operation.ActorId,
                    reservation,
                    operationId,
                    isTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
            throw;
        }

        return settled.Kind switch
        {
            ZLinkTargetReservation.SettleOutcomeKind.Applied => terminal,
            ZLinkTargetReservation.SettleOutcomeKind.TerminalFound => DecodeTerminal(
                settled.Terminal!,
                operation.ActorId
            ),
            ZLinkTargetReservation.SettleOutcomeKind.LeaseEnded =>
                throw new ZLinkTargetReservation.OutcomeUnconfirmedException(),
            _ => throw CreationStale(
                operation.ActorId,
                "Actor creation lost its reservation without a retained terminal."
            ),
        };

        async ValueTask ConcludeAsync(ZLinkAuthoritySnapshot? authority)
        {
            if (Interlocked.Exchange(ref concluded, 1) != 0)
                return;
            try
            {
                await (
                    authority is null
                        ? runtime.DiscardReservedActorAsync(ready.State, ready.Snapshot)
                        : runtime.PublishReservedActorAsync(ready.State, authority)
                ).ConfigureAwait(false);
            }
            finally
            {
                ready.Admission.Release();
                drainAdmissionLease.Dispose();
            }
        }
    }

    public async ValueTask<bool> DestroyAsync(
        ActorDestroyOperation operation,
        CancellationToken cancellationToken
    )
    {
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(operation.Actor.ActorId);
        var read = await authorityStore
            .ReadAuthorityAsync(key, cancellationToken)
            .ConfigureAwait(false);
        if (read is ZLinkAuthorityReadResult.Missing)
            return false;

        return await DestroyObservedAsync(
                operation,
                ((ZLinkAuthorityReadResult.Found)read).Snapshot,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask<bool> DestroyObservedAsync(
        ActorDestroyOperation operation,
        ZLinkAuthoritySnapshot snapshot,
        CancellationToken cancellationToken
    )
    {
        if (
            snapshot.ObjectGeneration != operation.Actor.ObjectGeneration
            || snapshot.AuthorityOwnerGeneration != operation.AuthorityOwnerGeneration
            || snapshot.OwnerLeaseGeneration <= 0
            || (ulong)snapshot.OwnerLeaseGeneration != operation.OwnerLeaseGeneration
            || snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.Actor
        )
            throw Stale(operation.Actor.ActorId, "The Actor destroy authority fence is stale.");
        if (
            !ZLinkActorAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var authority)
            || authority.State
                is not (ZLinkActorAuthorityState.Ready or ZLinkActorAuthorityState.Closing)
            || authority.NodeRid != operation.TargetNodeRid
            || authority.NodeGeneration != operation.TargetNodeGeneration
            || authority.NodeRid != node.RoutingId
            || authority.NodeGeneration != node.MeshStatus().LifecycleGeneration
        )
            throw Stale(
                operation.Actor.ActorId,
                "The Actor is moving or its current owner changed."
            );
        if (
            !runtime.TryGetActorState(operation.Actor.ActorId, out var state)
            || state.IsDispatchBlocked && !state.IsTeardownPending
            || state.NativeActorRef is not { } current
            || state.Actor is not { } instance
            || current.Generation != operation.Actor.ObjectGeneration
            || current.NodeRid != node.RoutingId
        )
        {
            var read = await authorityStore
                .ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(operation.Actor.ActorId),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                read is ZLinkAuthorityReadResult.Missing
                || read is ZLinkAuthorityReadResult.Found found
                    && found.Snapshot.ObjectGeneration > snapshot.ObjectGeneration
            )
                return true;
            throw Stale(
                operation.Actor.ActorId,
                "The current owner does not contain the exact Actor incarnation."
            );
        }

        await runtime
            .DestroyActorAsync(node.RoutingId, instance, cancellationToken)
            .ConfigureAwait(false);
        return true;
    }

    private ValueTask<ActorCreateOperationTerminal> FailAsync(
        ActorCreateOperation operation,
        ZLinkCreationOperationId operationId,
        ZLinkObjectReservation reservation,
        Func<bool> isTargetLive,
        CancellationToken cancellationToken
    )
    {
        var terminal = new ActorCreateOperationTerminal(
            RequestResult.InternalError,
            Pb.FrameworkErrorCode.ActorCreateFailed
        );
        return CompleteAsync(
            operation,
            operationId,
            reservation,
            terminal,
            isTargetLive,
            cancellationToken,
            allowFailFallback: false
        );
    }

    private async ValueTask<ActorCreateOperationTerminal> CompleteAsync(
        ActorCreateOperation operation,
        ZLinkCreationOperationId operationId,
        ZLinkObjectReservation reservation,
        ActorCreateOperationTerminal terminal,
        Func<bool> isTargetLive,
        CancellationToken cancellationToken,
        bool allowFailFallback = true
    )
    {
        ZLinkCreationTerminalPublication publication;
        try
        {
            publication = Publication(operation, operationId, terminal);
            if (
                allowFailFallback
                && publication.TerminalEnvelope.Length > ZLinkLocationStoreLimits.MaximumValueBytes
            )
                throw new ArgumentException(
                    "The creation terminal exceeds the Location Store value limit."
                );
        }
        catch (Exception) when (allowFailFallback)
        {
            return await FailAsync(
                    operation,
                    operationId,
                    reservation,
                    isTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        ZLinkObjectCreationCompletion completion =
            terminal.Completion?.Result == ActorCreateResult.Rejected
                ? new ZLinkObjectCreationCompletion.Rejected(publication)
                : new ZLinkObjectCreationCompletion.Failed(publication);
        ZLinkTargetReservation.SettleOutcome settled;
        try
        {
            settled = await ZLinkTargetReservation
                .SettleDetachedForCallerAsync(
                    runtime,
                    authorityStore,
                    reservation,
                    operationId,
                    isTargetLive,
                    (current, token) =>
                        authorityStore.CompleteCreationAsync(current, completion, token),
                    static result =>
                        result
                            is ZLinkObjectCreationCompleteResult.Rejected
                                or ZLinkObjectCreationCompleteResult.Failed,
                    static result =>
                        result is ZLinkObjectCreationCompleteResult.AlreadyCompleted existing
                            ? existing.Terminal
                            : null,
                    static _ => null,
                    static _ => ValueTask.CompletedTask,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (ArgumentException) when (allowFailFallback)
        {
            return await FailAsync(
                    operation,
                    operationId,
                    reservation,
                    isTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
            when (error is not OperationCanceledException
                && error is not ZLinkTargetReservation.OutcomeUnconfirmedException
                && error is not ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DataLost }
            )
        {
            await TryAbortReservationAsync(
                    operation.ActorId,
                    reservation,
                    operationId,
                    isTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
            throw;
        }
        return settled.Kind switch
        {
            ZLinkTargetReservation.SettleOutcomeKind.Applied => terminal,
            ZLinkTargetReservation.SettleOutcomeKind.TerminalFound => DecodeTerminal(
                settled.Terminal!,
                operation.ActorId
            ),
            ZLinkTargetReservation.SettleOutcomeKind.LeaseEnded =>
                throw new ZLinkTargetReservation.OutcomeUnconfirmedException(),
            _ => throw CreationStale(
                operation.ActorId,
                "Actor creation lost its reservation without a retained terminal."
            ),
        };
    }

    private async ValueTask TryAbortReservationAsync(
        string actorId,
        ZLinkObjectReservation reservation,
        ZLinkCreationOperationId operationId,
        Func<bool> isTargetLive,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await AbortReservationAsync(
                    actorId,
                    reservation,
                    operationId,
                    isTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch
        {
            // Keep the primary completion error when best-effort cleanup cannot settle.
        }
    }

    private async ValueTask AbortReservationAsync(
        string actorId,
        ZLinkObjectReservation reservation,
        ZLinkCreationOperationId operationId,
        Func<bool> isTargetLive,
        CancellationToken cancellationToken
    )
    {
        var settled = await ZLinkTargetReservation
            .SettleDetachedForCallerAsync(
                runtime,
                authorityStore,
                reservation,
                operationId,
                isTargetLive,
                (current, token) => authorityStore.AbortAsync(current, token),
                static result =>
                    result
                        is ZLinkObjectAbortResult.Aborted
                            or ZLinkObjectAbortResult.AlreadyAborted,
                static _ => null,
                static _ => null,
                static _ => ValueTask.CompletedTask,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (settled.Kind == ZLinkTargetReservation.SettleOutcomeKind.LeaseEnded)
            throw new ZLinkTargetReservation.OutcomeUnconfirmedException();
    }

    private static ZLinkCreationTerminalPublication Publication(
        ActorCreateOperation operation,
        ZLinkCreationOperationId operationId,
        ActorCreateOperationTerminal terminal
    ) =>
        new(
            operationId,
            ZLinkActorCreationTerminalCodec.Encode(terminal),
            DateTimeOffset
                .FromUnixTimeMilliseconds(checked((long)operation.DeadlineUnixMs))
                .Add(ZLinkServiceRuntimeRules.ActorCreationTerminalRetention)
        );

    private ActorCreateOperationTerminal DecodeTerminal(
        ZLinkCreationTerminalRecord record,
        string actorId
    )
    {
        var decoded = ZLinkActorCreationTerminalCodec.DecodeRetained(record, actorId);
        ActorCreateCompletion? completion = null;
        if (ZLinkActorCreationTerminalCodec.ProjectCompletion(decoded.Creation) is { } retained)
            completion = new ActorCreateCompletion(
                retained.Result,
                new ActorRef(retained.ActorId, retained.ObjectGeneration, meshName, node.RoutingId)
            );
        return new ActorCreateOperationTerminal(
            ZLinkActorCreationTerminalCodec.Result(decoded),
            ZLinkActorCreationTerminalCodec.FailureCode(decoded),
            completion,
            decoded.PayloadDescriptor is { } descriptor ? (descriptor, decoded.Payload) : null
        );
    }

    private (Pb.PayloadDescriptor, ByteString)? EncodeReply(ZLinkMessage? reply)
    {
        if (reply is null)
            return null;
        var encoded = reply.Encode(codecs);
        return (
            new()
            {
                PacketName = ZLinkApplicationPayloadEnvelopeCodec.CreationPacketName,
                ContentType = encoded.ContentType,
            },
            UnsafeByteOperations.UnsafeWrap(encoded.Payload.Bytes)
        );
    }

    private static ZLinkFrameworkException RouteNotConnected(string actorId, string message) =>
        new(ZLinkFrameworkErrorKind.Unavailable, message, ZLinkRetryAdvice.RetryAfterBackoff)
        {
            FrameworkFailureCode = (int)Pb.FrameworkErrorCode.RouteNotConnected,
        };

    private static ZLinkFrameworkException CreationStale(string actorId, string message) =>
        Stale(actorId, message, Pb.FrameworkErrorCode.ActorLocationStale);

    private static ZLinkFrameworkException Stale(
        string actorId,
        string message,
        Pb.FrameworkErrorCode code = Pb.FrameworkErrorCode.Unspecified
    ) =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            string.IsNullOrEmpty(actorId) ? message : $"Actor '{actorId}': {message}",
            ZLinkRetryAdvice.RetryAfterBackoff
        )
        {
            FrameworkFailureCode = (int)code,
        };

    /// <summary>What the Ready commit makes visible, settled before that commit.</summary>
    private sealed record ReadyActor(
        ZLinkActorRuntimeState State,
        ZLinkActorAuthorityPayload Authority,
        ZLinkAuthoritySnapshot Snapshot,
        ActorRef Actor,
        ZLinkActivationConcurrencyAdmission.Lease Admission
    );
}
