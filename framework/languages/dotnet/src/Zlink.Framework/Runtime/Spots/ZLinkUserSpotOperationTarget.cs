// SPDX-License-Identifier: Elastic-2.0

using System.Globalization;
using System.Runtime.ExceptionServices;
using Zlink.Framework.Internal;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkUserSpotOperationTarget(
    IZLinkLocationRepository authorityStore,
    ZLinkSpotNodeCatalog catalog,
    IZLinkBackendSpotNode node,
    ZLinkSpotNodeRegistration registration,
    ZLinkCodecRegistryBuilder codecs,
    ZLinkLocationLifecycle? locationLifecycle = null
) : IUserSpotOperationTarget
{
    private readonly ZLinkTargetReservationTracker _reservations = new(
        authorityStore,
        () => locationLifecycle?.IsOwnerAdmissionOpen ?? catalog.Runtime.IsAcceptingApplicationWork
    );

    private static readonly byte[] FailedEnvelope = ZLinkActorCreationTerminalCodec.Encode(
        new Pb.CreationOperationTerminalV2
        {
            TerminalResult = ZLinkServiceWireCodec.ToWireRequestResult(RequestResult.InternalError),
            FailureCode = Pb.FrameworkErrorCode.SpotCreateFailed,
        }
    );

    internal void OnOwnerLeaseRenewed(ZLinkOwnerLeaseRenewal _)
    {
        if (!_reservations.HasUnsettled)
            return;
        catalog.Runtime.TryRunDetached(
            "user-spot-reservation-release",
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

    private static byte[] EncodeUserSpotCreated(
        string spotId,
        ulong objectGeneration,
        IReadOnlyList<ReadOnlyMemory<byte>>? replyParts
    )
    {
        var terminal = new Pb.CreationOperationTerminalV2
        {
            TerminalResult = ZLinkServiceWireCodec.ToWireRequestResult(RequestResult.Ok),
            Creation = new Pb.ActorCreateTerminal
            {
                Case2 = new() { ActorId = spotId, ActorObjectGeneration = objectGeneration },
            },
        };
        if (replyParts is not null)
        {
            terminal.PayloadDescriptor = ZLinkServiceWireCodec.FrameworkMultipartDescriptor();
            terminal.Payload = Google.Protobuf.ByteString.CopyFrom(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(replyParts)
            );
        }
        return ZLinkActorCreationTerminalCodec.Encode(terminal);
    }

    private static byte[] EncodeRejected(
        string spotId,
        ulong objectGeneration,
        IReadOnlyList<ReadOnlyMemory<byte>>? replyParts
    )
    {
        var terminal = new Pb.CreationOperationTerminalV2
        {
            TerminalResult = ZLinkServiceWireCodec.ToWireRequestResult(RequestResult.Ok),
            Creation = new Pb.ActorCreateTerminal
            {
                Case3 = new() { ActorId = spotId, ActorObjectGeneration = objectGeneration },
            },
        };
        if (replyParts is not null)
        {
            terminal.PayloadDescriptor = ZLinkServiceWireCodec.FrameworkMultipartDescriptor();
            terminal.Payload = Google.Protobuf.ByteString.CopyFrom(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(replyParts)
            );
        }
        return ZLinkActorCreationTerminalCodec.Encode(terminal);
    }

    public ValueTask<UserSpotOperationTerminal> CreateAsync(
        UserSpotCreateOperation operation,
        CancellationToken cancellationToken
    ) => CreateAsync(operation, cancellationToken, replyAdmissionLease: null);

    public ValueTask<UserSpotOperationTerminal> CreateAsync(
        UserSpotCreateOperation operation,
        CancellationToken cancellationToken,
        ZLinkDrainAdmissionGate.ActorAdmissionLease? replyAdmissionLease
    ) =>
        CreateAsync(
            operation,
            cancellationToken,
            preserveApplicationException: false,
            replyAdmissionLease: replyAdmissionLease
        );

    internal async ValueTask<UserSpotOperationTerminal> CreateAsync(
        UserSpotCreateOperation operation,
        CancellationToken cancellationToken,
        bool preserveApplicationException,
        ZLinkDrainAdmissionGate.ActorAdmissionLease? replyAdmissionLease = null,
        long? acceptedCreationTerm = null
    )
    {
        var operationId = new ZLinkCreationOperationId(
            operation.SourceNodeRid,
            operation.SourceNodeGeneration,
            operation.OperationId.High,
            operation.OperationId.Low
        );
        cancellationToken.ThrowIfCancellationRequested();

        // Location runtime §7: target verifies admission, type, and host run generation before
        // creating a reservation; any failure before reserving answers Unavailable/routeNotConnected.
        var nodeStatus = node.MeshStatus();
        if (
            nodeStatus.LifecycleGeneration != operation.TargetNodeGeneration
            || operation.TargetNodeRid != node.RoutingId
            || !catalog.Runtime.IsAcceptingApplicationWork
            || (
                acceptedCreationTerm is null && locationLifecycle is { IsOwnerAdmissionOpen: false }
            )
            || !registration.SpotRelocations.TryGetValue(operation.StableType, out var factory)
        )
            throw RouteNotConnected(
                operation.SpotId,
                $"Host cannot create User Spot '{operation.SpotId}' of type '{operation.StableType}'."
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
                    operation.SpotId,
                    $"Host owner admission is closed for User Spot '{operation.SpotId}'."
                );
            }
        }
        else
            creationTerm = catalog.Runtime.CurrentLocationExecutionTerm;
        var createdAttempt = catalog.Runtime.CurrentLocationAttemptNumber;

        var drainAdmission = replyAdmissionLease?.Retain();
        if (
            drainAdmission is null
            && !catalog.Runtime.DrainAdmission.TryEnterActorAdmission(out drainAdmission)
        )
            throw RouteNotConnected(
                operation.SpotId,
                $"Host is closing admission and cannot create User Spot '{operation.SpotId}'."
            );
        ZLinkDrainAdmissionGate.ActorAdmissionLease? drainAdmissionLease = drainAdmission;
        try
        {
            return await CreateAdmittedAsync(
                    operation,
                    operationId,
                    factory,
                    creationTerm,
                    createdAttempt,
                    acceptedCreationTerm is not null,
                    drainAdmissionLease,
                    () => drainAdmissionLease = null,
                    cancellationToken,
                    preserveApplicationException
                )
                .ConfigureAwait(false);
        }
        finally
        {
            drainAdmissionLease?.Dispose();
        }
    }

    private async ValueTask<UserSpotOperationTerminal> CreateAdmittedAsync(
        UserSpotCreateOperation operation,
        ZLinkCreationOperationId operationId,
        ZLinkObjectRelocationRegistration factory,
        long creationTerm,
        long createdAttempt,
        bool isAcceptedLocalCreation,
        ZLinkDrainAdmissionGate.ActorAdmissionLease drainAdmissionLease,
        Action clearDrainLease,
        CancellationToken cancellationToken,
        bool preserveApplicationException
    )
    {
        if (locationLifecycle is null)
            throw RouteNotConnected(
                operation.SpotId,
                $"Host owner lease is not active for User Spot '{operation.SpotId}'."
            );
        try
        {
            await locationLifecycle
                .WaitForExecutionTermAsync(creationTerm, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (ZLinkFrameworkException) when (!isAcceptedLocalCreation)
        {
            throw RouteNotConnected(
                operation.SpotId,
                $"Host owner admission closed before reserving User Spot '{operation.SpotId}'."
            );
        }
        if (!locationLifecycle.TryGetLiveOwnerToken(out var owner))
            throw RouteNotConnected(
                operation.SpotId,
                $"Host owner lease is not active for User Spot '{operation.SpotId}'."
            );

        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(operation.SpotId);
        var creatingPayload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
            new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Creating,
                operation.StableType,
                operation.SpotId,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                registration.SpotMeshChannelName ?? registration.SpotNodeName,
                node.RoutingId,
                operation.TargetNodeGeneration
            )
        );
        var reserveRequest = new ZLinkObjectReservationRequest(
            ZLinkPlacementObjectKind.UserSpot,
            key,
            operation.StableType,
            ReadOnlyMemory<byte>.Empty,
            new ZLinkMeshNodeDescriptorKey(
                registration.SpotMeshChannelName ?? registration.SpotNodeName,
                node.RoutingId
            ),
            operation.TargetNodeGeneration,
            owner,
            creatingPayload,
            new ZLinkCapacityVector(
                0,
                1,
                new ZLinkSpotTypeCapacityDelta(
                    ZLinkPlacementObjectKind.UserSpot,
                    operation.StableType,
                    1
                )
            )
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
                return ReadTerminal(operation, reserveOutcome.Terminal!);
            case ZLinkTargetReservation.ReserveOutcomeKind.CapacityExhausted:
                throw RouteNotConnected(
                    operation.SpotId,
                    $"User Spot '{operation.SpotId}' placement capacity is exhausted."
                );
            case ZLinkTargetReservation.ReserveOutcomeKind.NotOwnReservation:
                throw Moving(operation.SpotId);
            case ZLinkTargetReservation.ReserveOutcomeKind.TypeMismatch:
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.TypeMismatch,
                    $"User Spot '{operation.SpotId}' is not registered as '{operation.StableType}'."
                );
            case ZLinkTargetReservation.ReserveOutcomeKind.GenerationExhausted:
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InternalFailure,
                    $"User Spot '{operation.SpotId}' generation counter is exhausted."
                );
            case ZLinkTargetReservation.ReserveOutcomeKind.Reserved:
                break;
            default:
                throw Moving(operation.SpotId);
        }

        var reservation = reserveOutcome.Reservation!;
        PreparedReservedSpot? prepared = null;
        var abortedWhilePreparing = false;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (locationLifecycle is not null)
                await locationLifecycle
                    .WaitForExecutionTermAsync(creationTerm, cancellationToken)
                    .ConfigureAwait(false);

            using var requestPayload = Message.From(operation.Payload.Span);
            var request = ZLinkMessage.FromEnvelopePayload(
                operation.ContentType,
                requestPayload,
                codecs
            );
            var preparation = catalog
                .PrepareReservedAsync(
                    factory.InstanceType,
                    operation.SpotId,
                    reservation.ObjectGeneration,
                    reservation.AuthorityOwnerGeneration,
                    request,
                    cancellationToken
                )
                .AsTask();
            await ((Task)preparation)
                .WaitAsync(cancellationToken)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (!preparation.IsCompleted)
            {
                abortedWhilePreparing = true;
                StartDetachedAbortReservation(reservation, operationId, IsTargetLive);
                catalog.Runtime.TryRunDetached(
                    "user-spot-prepare-discard",
                    async _ =>
                    {
                        try
                        {
                            var late = await preparation.ConfigureAwait(false);
                            await catalog.DiscardReservedAsync(late).ConfigureAwait(false);
                        }
                        catch
                        {
                            // Factory failed or canceled after caller deadline elapsed.
                        }
                    }
                );
                cancellationToken.ThrowIfCancellationRequested();
            }
            prepared = await preparation.ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            if (locationLifecycle is not null)
                await locationLifecycle
                    .WaitForExecutionTermAsync(creationTerm, cancellationToken)
                    .ConfigureAwait(false);
            prepared.Activation.SetExecutionIncarnation(creationTerm, createdAttempt);
        }
        catch (Exception exception)
            when (ZLinkCreationApplicationException.IsPrimary(exception)
                && !cancellationToken.IsCancellationRequested
            )
        {
            var terminal = await FailAsync(
                    operation,
                    operationId,
                    reservation,
                    IsTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                preserveApplicationException
                && terminal.Result == RequestResult.InternalError
                && terminal.FailureCode == Pb.FrameworkErrorCode.SpotCreateFailed
            )
                ExceptionDispatchInfo.Throw(
                    ZLinkCreationApplicationException.UnwrapPrimary(exception)
                );
            return terminal;
        }
        catch
        {
            try
            {
                if (prepared is not null)
                    await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
            }
            finally
            {
                if (!abortedWhilePreparing)
                    await AbortReservationAsync(
                            reservation,
                            operationId,
                            IsTargetLive,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
            }
            cancellationToken.ThrowIfCancellationRequested();
            throw;
        }
        if (prepared.Response is { Accepted: false } rejectedResponse)
        {
            try
            {
                await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
            }
            catch (Exception cleanupFailure)
            {
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"user_spot_rejected_discard_failed spot={operation.SpotId} exception={cleanupFailure.GetType().Name} message={cleanupFailure.Message}"
                );
            }
            UserSpotOperationTerminal rejectedTerminal;
            byte[] rejectedEnvelope;
            try
            {
                rejectedTerminal = SuccessCreate(
                    UserSpotCreateResult.Rejected,
                    operation,
                    reservation.ObjectGeneration,
                    rejectedResponse.Reply
                );
                rejectedEnvelope = EncodeRejected(
                    operation.SpotId,
                    reservation.ObjectGeneration,
                    rejectedTerminal.ReplyParts
                );
                if (rejectedEnvelope.Length > ZLinkLocationStoreLimits.MaximumValueBytes)
                    throw new ArgumentException(
                        "The creation terminal exceeds the Location Store value limit."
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
                    new ZLinkObjectCreationCompletion.Rejected(
                        Publication(operation, operationId, rejectedEnvelope)
                    ),
                    rejectedTerminal,
                    IsTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        UserSpotOperationTerminal createdTerminal;
        ZLinkCreationTerminalPublication createdPublication;
        byte[] readyPayload;
        try
        {
            createdTerminal = SuccessCreate(
                prepared.Existing ? UserSpotCreateResult.Existing : UserSpotCreateResult.Created,
                operation,
                reservation.ObjectGeneration,
                prepared.Response?.Reply
            );
            var createdEnvelope = EncodeUserSpotCreated(
                operation.SpotId,
                reservation.ObjectGeneration,
                createdTerminal.ReplyParts
            );
            if (createdEnvelope.Length > ZLinkLocationStoreLimits.MaximumValueBytes)
                throw new ArgumentException(
                    "The creation terminal exceeds the Location Store value limit."
                );
            createdPublication = Publication(operation, operationId, createdEnvelope);
            readyPayload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
                new ZLinkUserSpotAuthorityPayload(
                    ZLinkUserSpotAuthorityState.Ready,
                    operation.StableType,
                    operation.SpotId,
                    owner.OwnerId,
                    checked((ulong)owner.LeaseGeneration),
                    registration.SpotMeshChannelName ?? registration.SpotNodeName,
                    node.RoutingId,
                    operation.TargetNodeGeneration
                )
            );
        }
        catch (Exception)
        {
            await DiscardPreparedSafelyAsync(prepared).ConfigureAwait(false);
            return await FailAsync(
                    operation,
                    operationId,
                    reservation,
                    IsTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (
                catalog
                    .Runtime.Registration.CreationDeadlineTimeProvider.GetUtcNow()
                    .ToUnixTimeMilliseconds() >= checked((long)operation.DeadlineUnixMs)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    $"User Spot '{operation.SpotId}' creation deadline elapsed before Ready commit.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
        }
        catch
        {
            try
            {
                await DiscardPreparedSafelyAsync(prepared with { Admission = null })
                    .ConfigureAwait(false);
                await AbortReservationAsync(
                        reservation,
                        operationId,
                        IsTargetLive,
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }
            finally
            {
                prepared.Admission?.Release();
            }
            throw;
        }
        var concluded = 0;
        // The outcome of the Ready commit ends drain admission.
        clearDrainLease();
        ZLinkTargetReservation.SettleOutcome settled;
        try
        {
            settled = await ZLinkTargetReservation
                .SettleDetachedForCallerAsync(
                    catalog.Runtime,
                    authorityStore,
                    reservation,
                    operationId,
                    IsTargetLive,
                    (current, token) =>
                        authorityStore.CompleteCreationAsync(
                            current,
                            new ZLinkObjectCreationCompletion.Created(
                                readyPayload,
                                createdPublication
                            ),
                            token
                        ),
                    static result => result is ZLinkObjectCreationCompleteResult.Created,
                    static result =>
                        result is ZLinkObjectCreationCompleteResult.AlreadyCompleted completed
                            ? completed.Terminal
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
                    IsTargetLive,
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
                    reservation,
                    operationId,
                    IsTargetLive,
                    cancellationToken
                )
                .ConfigureAwait(false);
            throw;
        }

        return settled.Kind switch
        {
            ZLinkTargetReservation.SettleOutcomeKind.Applied => createdTerminal,
            ZLinkTargetReservation.SettleOutcomeKind.TerminalFound => ReadTerminal(
                operation,
                settled.Terminal!
            ),
            ZLinkTargetReservation.SettleOutcomeKind.LeaseEnded =>
                throw new ZLinkTargetReservation.OutcomeUnconfirmedException(),
            _ => throw Moving(operation.SpotId),
        };

        async ValueTask ConcludeAsync(ZLinkAuthoritySnapshot? authority)
        {
            if (Interlocked.Exchange(ref concluded, 1) != 0)
                return;
            try
            {
                if (authority is null)
                    await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
                else
                    await catalog
                        .PublishReservedAsync(prepared, operation.StableType, authority)
                        .ConfigureAwait(false);
            }
            finally
            {
                drainAdmissionLease.Dispose();
            }
        }
    }

    public async ValueTask<UserSpotOperationTerminal> CloseAsync(
        UserSpotCloseOperation operation,
        CancellationToken cancellationToken
    )
    {
        var closed = await catalog
            .CloseReservedAsync(
                operation.Target.SpotId,
                DateTimeOffset.FromUnixTimeMilliseconds(checked((long)operation.DeadlineUnixMs)),
                operation.Target,
                cancellationToken
            )
            .ConfigureAwait(false);
        return new UserSpotOperationTerminal(
            RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified,
            new UserSpotCloseCompletion(closed)
        );
    }

    private ValueTask<UserSpotOperationTerminal> FailAsync(
        UserSpotCreateOperation operation,
        ZLinkCreationOperationId operationId,
        ZLinkObjectReservation reservation,
        Func<bool> isTargetLive,
        CancellationToken cancellationToken
    )
    {
        var terminal = new UserSpotOperationTerminal(
            RequestResult.InternalError,
            Pb.FrameworkErrorCode.SpotCreateFailed
        );
        return CompleteAsync(
            operation,
            operationId,
            reservation,
            new ZLinkObjectCreationCompletion.Failed(
                Publication(operation, operationId, FailedEnvelope)
            ),
            terminal,
            isTargetLive,
            cancellationToken,
            allowFailFallback: false
        );
    }

    private static ZLinkCreationTerminalPublication Publication(
        UserSpotCreateOperation operation,
        ZLinkCreationOperationId operationId,
        byte[] envelope
    ) =>
        new(
            operationId,
            envelope,
            DateTimeOffset
                .FromUnixTimeMilliseconds(checked((long)operation.DeadlineUnixMs))
                .Add(ZLinkCreationTerminalPublication.Retention)
        );

    private async ValueTask<UserSpotOperationTerminal> CompleteAsync(
        UserSpotCreateOperation operation,
        ZLinkCreationOperationId operationId,
        ZLinkObjectReservation reservation,
        ZLinkObjectCreationCompletion completion,
        UserSpotOperationTerminal terminal,
        Func<bool> isTargetLive,
        CancellationToken cancellationToken,
        bool allowFailFallback = true
    )
    {
        ZLinkTargetReservation.SettleOutcome settled;
        try
        {
            settled = await ZLinkTargetReservation
                .SettleDetachedForCallerAsync(
                    catalog.Runtime,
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
                        result is ZLinkObjectCreationCompleteResult.AlreadyCompleted completed
                            ? completed.Terminal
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
            ZLinkTargetReservation.SettleOutcomeKind.TerminalFound => ReadTerminal(
                operation,
                settled.Terminal!
            ),
            ZLinkTargetReservation.SettleOutcomeKind.LeaseEnded =>
                throw new ZLinkTargetReservation.OutcomeUnconfirmedException(),
            _ => throw Moving(operation.SpotId),
        };
    }

    private async ValueTask DiscardPreparedSafelyAsync(PreparedReservedSpot prepared)
    {
        try
        {
            await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
        }
        catch (Exception cleanupFailure)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"user_spot_discard_failed spot={prepared.Activation.SpotId} exception={cleanupFailure.GetType().Name} message={cleanupFailure.Message}"
            );
        }
    }

    private async ValueTask TryAbortReservationAsync(
        ZLinkObjectReservation reservation,
        ZLinkCreationOperationId operationId,
        Func<bool> isTargetLive,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await AbortReservationAsync(reservation, operationId, isTargetLive, cancellationToken)
                .ConfigureAwait(false);
        }
        catch
        {
            // Keep the primary completion error when best-effort cleanup cannot settle.
        }
    }

    private void StartDetachedAbortReservation(
        ZLinkObjectReservation reservation,
        ZLinkCreationOperationId operationId,
        Func<bool> isTargetLive
    )
    {
        var abort = ZLinkTargetReservation.SettleDetachedAsync(
            catalog.Runtime,
            authorityStore,
            reservation,
            operationId,
            isTargetLive,
            (current, token) => authorityStore.AbortAsync(current, token),
            static result =>
                result is ZLinkObjectAbortResult.Aborted or ZLinkObjectAbortResult.AlreadyAborted,
            static _ => null,
            static _ => null,
            static _ => ValueTask.CompletedTask
        );
        _ = abort.ContinueWith(
            static t => _ = t.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
    }

    private async ValueTask AbortReservationAsync(
        ZLinkObjectReservation reservation,
        ZLinkCreationOperationId operationId,
        Func<bool> isTargetLive,
        CancellationToken cancellationToken
    )
    {
        var settled = await ZLinkTargetReservation
            .SettleDetachedForCallerAsync(
                catalog.Runtime,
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

    private UserSpotOperationTerminal ReadTerminal(
        UserSpotCreateOperation operation,
        ZLinkCreationTerminalRecord terminal
    )
    {
        if (!ZLinkActorCreationTerminalCodec.TryDecode(terminal.TerminalEnvelope, out var decoded))
            throw Protocol(
                operation.SpotId,
                "The retained User Spot creation terminal is invalid."
            );
        var result = ZLinkActorCreationTerminalCodec.Result(decoded);
        var failureCode = ZLinkActorCreationTerminalCodec.FailureCode(decoded);
        if (result != RequestResult.Ok)
            return new UserSpotOperationTerminal(result, failureCode);
        if (
            ZLinkActorCreationTerminalCodec.ProjectCompletion(decoded.Creation) is not { } projected
        )
            throw Protocol(
                operation.SpotId,
                "The retained User Spot creation terminal is invalid."
            );
        IReadOnlyList<ReadOnlyMemory<byte>>? replyParts = null;
        if (decoded.PayloadDescriptor is not null)
        {
            if (
                !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(
                    decoded.Payload.Span,
                    out var parts
                )
            )
                throw Protocol(
                    operation.SpotId,
                    "The retained User Spot creation reply is invalid."
                );
            try
            {
                replyParts = parts
                    .Select(static part => (ReadOnlyMemory<byte>)part.AsReadOnlyMemory().ToArray())
                    .ToArray();
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }
        }
        return new UserSpotOperationTerminal(
            result,
            failureCode,
            new UserSpotCreateCompletion(
                projected.Result switch
                {
                    ActorCreateResult.Existing => UserSpotCreateResult.Existing,
                    ActorCreateResult.Created => UserSpotCreateResult.Created,
                    _ => UserSpotCreateResult.Rejected,
                },
                projected.ActorId,
                projected.ObjectGeneration
            ),
            replyParts
        );
    }

    private UserSpotOperationTerminal SuccessCreate(
        UserSpotCreateResult result,
        UserSpotCreateOperation operation,
        ulong objectGeneration,
        ZLinkMessage? reply
    )
    {
        return new UserSpotOperationTerminal(
            RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified,
            new UserSpotCreateCompletion(result, operation.SpotId, objectGeneration),
            EncodeReply(operation.Correlation, reply)
        );
    }

    private IReadOnlyList<ReadOnlyMemory<byte>>? EncodeReply(ulong correlation, ZLinkMessage? reply)
    {
        if (reply is null)
            return null;
        var encoded = reply.Encode(codecs);
        using var header = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Response,
                string.Empty,
                string.Empty,
                ZLinkEnvelopeCodec.DefaultContentType,
                correlation.ToString(CultureInfo.InvariantCulture),
                null,
                null,
                null,
                null
            ),
            encoded.ContentType
        );
        return [header.AsReadOnlySpan().ToArray(), encoded.Payload.Bytes];
    }

    private static ZLinkFrameworkException RouteNotConnected(string spotId, string message) =>
        new(ZLinkFrameworkErrorKind.Unavailable, message, ZLinkRetryAdvice.RetryAfterBackoff)
        {
            FrameworkFailureCode = (int)Pb.FrameworkErrorCode.RouteNotConnected,
        };

    private static ZLinkFrameworkException Moving(string spotId) =>
        Moving(spotId, "the authority changed during the operation");

    private static ZLinkFrameworkException Moving(string spotId, string reason) =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            $"User Spot '{spotId}': {reason}.",
            ZLinkRetryAdvice.RetryAfterBackoff
        )
        {
            FrameworkFailureCode = (int)Pb.FrameworkErrorCode.SpotMoving,
        };

    private static ZLinkFrameworkException Protocol(string spotId, string message) =>
        new(ZLinkFrameworkErrorKind.ProtocolError, $"User Spot '{spotId}': {message}");
}
