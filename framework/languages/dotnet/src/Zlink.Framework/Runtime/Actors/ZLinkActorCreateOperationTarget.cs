using System.Runtime.ExceptionServices;
using Google.Protobuf;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal sealed class ZLinkActorOperationTarget(
    IZLinkLocationRepository authorityStore,
    ZLinkFrameworkRuntime runtime,
    IZLinkBackendSpotNode node,
    string meshName,
    ZLinkSpotNodeRegistration registration,
    ZLinkCodecRegistryBuilder codecs
) : IActorCreateOperationTarget, IActorDestroyOperationTarget
{
    public async ValueTask<ActorCreateOperationTerminal> CreateAsync(
        ActorCreateOperation operation,
        CancellationToken cancellationToken
    )
    {
        return await CreateCoreAsync(
                operation,
                acceptedCreationTerm: null,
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
        return await CreateCoreAsync(operation, creationTerm, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask<ActorCreateOperationTerminal> CreateCoreAsync(
        ActorCreateOperation operation,
        long? acceptedCreationTerm,
        CancellationToken cancellationToken
    )
    {
        var operationId = new ZLinkCreationOperationId(
            operation.SourceNodeRid,
            operation.SourceNodeGeneration,
            operation.OperationId.High,
            operation.OperationId.Low
        );
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(operation.ActorId);
        var reservation = operation.Reservation.ToReservation(key, meshName);
        var locationLifecycle = runtime.LocationLifecycle;
        var creationTerm = acceptedCreationTerm ?? runtime.CurrentLocationExecutionTerm;
        ZLinkFrameworkException? closedAtReceipt = null;
        if (locationLifecycle is not null && acceptedCreationTerm is null)
        {
            try
            {
                creationTerm = locationLifecycle.CaptureOwnerExecutionTerm();
            }
            catch (ZLinkFrameworkException closed)
            {
                closedAtReceipt = closed;
            }
        }
        var createdAttempt = runtime.CurrentLocationAttemptNumber;
        var (retained, snapshot) = await reservation
            .ReadCreationStateAsync(authorityStore, operationId, cancellationToken)
            .ConfigureAwait(false);
        // The call that prepared the Actor also opens it, whatever happened to its response.
        if (retained is not null)
            return DecodeTerminal(retained, operation.ActorId);
        if (snapshot is null)
            throw CreationStale(operation.ActorId, "The reserved Actor authority is missing.");
        ValidateFence(operation, snapshot, reservation.TargetDescriptor);
        if (
            snapshot.ReservedCreation is not { } pending
            || !string.Equals(
                pending.ReservationId,
                operation.Reservation.ReservationId,
                StringComparison.Ordinal
            )
        )
            throw CreationStale(
                operation.ActorId,
                "The Actor creation reservation no longer matches."
            );
        if (closedAtReceipt is not null)
        {
            await authorityStore
                .AbortAsync(reservation, CancellationToken.None)
                .ConfigureAwait(false);
            throw closedAtReceipt;
        }
        if (
            !ZLinkActorAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var authority)
            || authority.State != ZLinkActorAuthorityState.Creating
            || !string.Equals(authority.ActorId, operation.ActorId, StringComparison.Ordinal)
            || !string.Equals(authority.StableType, operation.StableType, StringComparison.Ordinal)
            || authority.NodeRid != node.RoutingId
            || authority.NodeGeneration != node.MeshStatus().LifecycleGeneration
        )
        {
            await authorityStore
                .AbortAsync(reservation, CancellationToken.None)
                .ConfigureAwait(false);
            throw Protocol(operation.ActorId, "The pending Actor authority payload is invalid.");
        }
        ReadOnlyMemory<byte>? content;
        try
        {
            content = await pending
                .ReadRecordAsync(authorityStore, cancellationToken)
                .ConfigureAwait(false);
        }
        catch
        {
            await authorityStore
                .AbortAsync(reservation, CancellationToken.None)
                .ConfigureAwait(false);
            throw;
        }
        ZLinkApplicationPayloadEnvelope application = default;
        if (
            content is not { } recordBytes
            || !ZLinkApplicationPayloadEnvelopeCodec.TryDecode(recordBytes, out application)
        )
            return await FailAsync(operation, operationId, reservation, CancellationToken.None)
                .ConfigureAwait(false);
        if (!registration.EntryAcceptsActor(operation.StableType))
        {
            //  A Framework failure before the callback: cancel exactly this
            //  reservation and return its capacity without a terminal; the
            //  requester excludes this host run generation (Actor model §6.3,
            //  Location runtime §7).
            await authorityStore
                .AbortAsync(reservation, CancellationToken.None)
                .ConfigureAwait(false);
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{operation.ActorId}': no registered Entry Spot type accepts '{operation.StableType}'.",
                ZLinkRetryAdvice.RetryAfterBackoff
            )
            {
                FrameworkFailureCode = (int)Pb.FrameworkErrorCode.RouteNotConnected,
            };
        }

        using var requestPayload = Message.From(application.Payload.Span);
        var request = ZLinkMessage.FromEnvelopePayload(
            application.ContentType,
            requestPayload,
            codecs
        );
        // Actor creation holds one activation admission from here until the Ready commit,
        // rejection or failure (MeshNode §5.1). A full admission fails the reservation.
        ZLinkActivationConcurrencyAdmission.Lease? admission = null;
        try
        {
            var published = new ActorRef(
                operation.ActorId,
                snapshot.ObjectGeneration,
                meshName,
                node.RoutingId
            );
            CreateActorResult prepared;
            ZLinkActorRuntimeState? reserved = null;
            try
            {
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"actor_create_prepare_start actor={operation.ActorId} target={node.RoutingId} generation={snapshot.ObjectGeneration} authority_generation={snapshot.AuthorityOwnerGeneration}"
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
                        snapshot.ObjectGeneration,
                        snapshot.AuthorityOwnerGeneration,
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
                            CancellationToken.None
                        )
                        .ConfigureAwait(false);
                await authorityStore
                    .AbortAsync(reservation, CancellationToken.None)
                    .ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                throw;
            }

            if (prepared.Response is { Accepted: false } rejected)
            {
                await runtime
                    .DiscardReservedActorAsync(operation.ActorId, reservation.ObjectGeneration)
                    .ConfigureAwait(false);
                return await CompleteAsync(
                        operation,
                        operationId,
                        reservation,
                        new ActorCreateOperationTerminal(
                            RequestResult.Ok,
                            Pb.FrameworkErrorCode.Unspecified,
                            new ActorCreateCompletion(ActorCreateResult.Rejected, default),
                            EncodeReply(rejected.Reply)
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            var readyAuthority = authority with
            {
                State = ZLinkActorAuthorityState.Ready,
                OwnerId = snapshot.OwnerId,
                OwnerLeaseGeneration = checked((ulong)snapshot.OwnerLeaseGeneration),
                MeshName = meshName,
                NodeRid = node.RoutingId,
                NodeGeneration = node.MeshStatus().LifecycleGeneration,
            };
            var ready = new ReadyActor(
                reserved!,
                readyAuthority,
                snapshot with
                {
                    Payload = ZLinkActorAuthorityPayloadCodec.Encode(readyAuthority),
                    Allocation = snapshot.Allocation with
                    {
                        State = ZLinkPlacementAllocationState.Active,
                    },
                    ReservedCreation = null,
                },
                published,
                admission!
            );
            // The outcome of the commit ends the activation, not this call.
            admission = null;
            return await CommitReadyAsync(
                    operation,
                    operationId,
                    reservation,
                    ready,
                    prepared.Response?.Reply,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            admission?.Release();
        }
    }

    private static void ThrowIfDeadlineElapsed(ActorCreateOperation operation, string phase)
    {
        if (
            DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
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
        CancellationToken cancellationToken
    )
    {
        ActorCreateOperationTerminal? terminal = null;
        ZLinkObjectCreationCompleteResult.Created? committed = null;
        ExceptionDispatchInfo? failure = null;
        var commitSubmitted = false;
        try
        {
            await runtime
                .TrackReservedActorAsync(ready.State, ready.Snapshot, ready.Authority)
                .ConfigureAwait(false);
            terminal = new ActorCreateOperationTerminal(
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorCreateCompletion(ActorCreateResult.Created, ready.Actor),
                EncodeReply(reply)
            );
            if (
                runtime.CheckLocationExecutionTerm(ready.State.ExecutionTerm)
                != ZLinkObjectExecutionStatus.Allowed
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    $"Actor '{operation.ActorId}' execution right changed before Ready write."
                );
            cancellationToken.ThrowIfCancellationRequested();
            ThrowIfDeadlineElapsed(operation, "Ready commit");
            commitSubmitted = true;
            committed =
                await authorityStore
                    .CompleteCreationAsync(
                        reservation,
                        new ZLinkObjectCreationCompletion.Created(
                            ready.Snapshot.Payload,
                            Publication(operation, operationId, terminal)
                        ),
                        CancellationToken.None
                    )
                    .ConfigureAwait(false) as ZLinkObjectCreationCompleteResult.Created;
        }
        catch (Exception exception)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"actor_create_complete_failed actor={operation.ActorId} target={node.RoutingId} exception={exception.GetType().Name} message={exception.Message}"
            );
            failure = ExceptionDispatchInfo.Capture(exception);
        }
        if (committed is not null)
        {
            await ConcludeAsync(committed.Snapshot).ConfigureAwait(false);
            return terminal!;
        }

        if (!commitSubmitted)
        {
            await ZLinkCreationSettlement
                .AbortBeforeCommitAsync(
                    authorityStore,
                    reservation,
                    () => runtime.DiscardReservedActorAsync(ready.State, ready.Snapshot),
                    ready.Admission.Release
                )
                .ConfigureAwait(false);
            failure?.Throw();
            throw CreationStale(
                operation.ActorId,
                "Actor creation lost its reservation before Ready commit."
            );
        }

        var settled = await runtime
            .SettleCreationAsync(
                authorityStore,
                reservation,
                operationId,
                outcome => ConcludeAsync(outcome?.Committed)
            )
            .ConfigureAwait(false);
        if (settled.Terminal is { } retained)
            return DecodeTerminal(retained, operation.ActorId);
        if (settled.Committed is not null && terminal is not null)
            return terminal;
        failure?.Throw();
        throw CreationStale(
            operation.ActorId,
            "Actor creation lost its reservation without a retained terminal."
        );

        async ValueTask ConcludeAsync(ZLinkAuthoritySnapshot? authority)
        {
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
            // The owner removes the registry entry after the Delete CAS.
            // This call has already observed the exact incarnation, so a
            // completed deletion settles its destroy when there is no Task left to join.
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

    private async ValueTask<ActorCreateOperationTerminal> FailAsync(
        ActorCreateOperation operation,
        ZLinkCreationOperationId operationId,
        ZLinkObjectReservation reservation,
        CancellationToken cancellationToken
    )
    {
        var terminal = new ActorCreateOperationTerminal(
            RequestResult.InternalError,
            Pb.FrameworkErrorCode.ActorCreateFailed
        );
        return await CompleteAsync(operation, operationId, reservation, terminal, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask<ActorCreateOperationTerminal> CompleteAsync(
        ActorCreateOperation operation,
        ZLinkCreationOperationId operationId,
        ZLinkObjectReservation reservation,
        ActorCreateOperationTerminal terminal,
        CancellationToken cancellationToken
    )
    {
        var publication = Publication(operation, operationId, terminal);
        ZLinkObjectCreationCompletion completion =
            terminal.Completion?.Result == ActorCreateResult.Rejected
                ? new ZLinkObjectCreationCompletion.Rejected(publication)
                : new ZLinkObjectCreationCompletion.Failed(publication);
        return await authorityStore
            .CompleteCreationAsync(reservation, completion, cancellationToken)
            .ConfigureAwait(false) switch
        {
            ZLinkObjectCreationCompleteResult.Rejected
            or ZLinkObjectCreationCompleteResult.Failed => terminal,
            ZLinkObjectCreationCompleteResult.AlreadyCompleted existing => DecodeTerminal(
                existing.Terminal,
                operation.ActorId
            ),
            _ => await ReplayAfterConflictAsync(operationId, operation.ActorId)
                .ConfigureAwait(false),
        };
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

    private async ValueTask<ActorCreateOperationTerminal> ReplayAfterConflictAsync(
        ZLinkCreationOperationId operationId,
        string actorId
    )
    {
        var replay = await authorityStore
            .ReadCreationTerminalAsync(operationId, CancellationToken.None)
            .ConfigureAwait(false);
        if (replay is ZLinkCreationTerminalReadResult.Found found)
            return DecodeTerminal(found.Record, actorId);
        throw CreationStale(
            actorId,
            "Actor creation lost its reservation without a retained terminal."
        );
    }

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
                retained.Result == ActorCreateResult.Rejected
                    ? default
                    : new ActorRef(
                        retained.ActorId,
                        retained.ObjectGeneration,
                        meshName,
                        node.RoutingId
                    )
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

    private static void ValidateFence(
        ActorCreateOperation operation,
        ZLinkAuthoritySnapshot snapshot,
        ZLinkMeshNodeDescriptorKey targetDescriptor
    )
    {
        var fence = operation.Reservation;
        if (
            snapshot.ObjectGeneration != fence.ObjectGeneration
            || snapshot.AuthorityOwnerGeneration != fence.AuthorityOwnerGeneration
            || !string.Equals(
                snapshot.StoreVersion,
                fence.ExpectedStoreVersion,
                StringComparison.Ordinal
            )
            || snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.Actor
            || !string.Equals(
                snapshot.Allocation.StableType,
                operation.StableType,
                StringComparison.Ordinal
            )
            || snapshot.Allocation.Descriptor != targetDescriptor
            || snapshot.Allocation.DescriptorLifecycleGeneration != fence.TargetNodeGeneration
            || !string.Equals(snapshot.OwnerId, fence.TargetOwnerId, StringComparison.Ordinal)
            || snapshot.OwnerLeaseGeneration != checked((long)fence.TargetOwnerLeaseGeneration)
            || snapshot.Allocation.Capacity
                != new ZLinkCapacityVector(checked((int)fence.PendingCapacityDelta), 0, null)
        )
            throw CreationStale(
                operation.ActorId,
                "The Actor creation reservation fence is stale."
            );
    }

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

    private static ZLinkFrameworkException Protocol(string actorId, string message) =>
        new(
            ZLinkFrameworkErrorKind.ProtocolError,
            string.IsNullOrEmpty(actorId) ? message : $"Actor '{actorId}': {message}"
        );

    /// <summary>What the Ready commit makes visible, settled before that commit.</summary>
    private sealed record ReadyActor(
        ZLinkActorRuntimeState State,
        ZLinkActorAuthorityPayload Authority,
        ZLinkAuthoritySnapshot Snapshot,
        ActorRef Actor,
        ZLinkActivationConcurrencyAdmission.Lease Admission
    );
}
