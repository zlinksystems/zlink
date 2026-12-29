using System.Globalization;
using System.Runtime.ExceptionServices;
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
    private static readonly byte[] FailedEnvelope = ZLinkActorCreationTerminalCodec.Encode(
        new Pb.CreationOperationTerminalV2
        {
            TerminalResult = ZLinkServiceWireCodec.ToWireRequestResult(RequestResult.InternalError),
            FailureCode = Pb.FrameworkErrorCode.SpotCreateFailed,
        }
    );

    private static byte[] EncodeRejected(IReadOnlyList<ReadOnlyMemory<byte>>? replyParts)
    {
        var terminal = new Pb.CreationOperationTerminalV2
        {
            TerminalResult = ZLinkServiceWireCodec.ToWireRequestResult(RequestResult.Ok),
            Creation = new Pb.ActorCreateTerminal { Case3 = new() },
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
    ) => CreateAsync(operation, cancellationToken, preserveApplicationException: false);

    internal async ValueTask<UserSpotOperationTerminal> CreateAsync(
        UserSpotCreateOperation operation,
        CancellationToken cancellationToken,
        bool preserveApplicationException,
        long? acceptedCreationTerm = null
    )
    {
        var operationId = new ZLinkCreationOperationId(
            operation.SourceNodeRid,
            operation.SourceNodeGeneration,
            operation.OperationId.High,
            operation.OperationId.Low
        );
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(operation.SpotId);
        var reservation = operation.Reservation.ToReservation(key, registration.SpotNodeName);
        var creationTerm = acceptedCreationTerm ?? catalog.Runtime.CurrentLocationExecutionTerm;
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
        var createdAttempt = catalog.Runtime.CurrentLocationAttemptNumber;
        var (retained, snapshot) = await reservation
            .ReadCreationStateAsync(authorityStore, operationId, cancellationToken)
            .ConfigureAwait(false);
        if (retained is not null)
            return ReadTerminal(operation, retained);
        if (snapshot is null)
            throw Moving(operation.SpotId);
        if (
            snapshot.Allocation.State == ZLinkPlacementAllocationState.Active
            && snapshot.ObjectGeneration == reservation.ObjectGeneration
        )
            return SuccessCreate(UserSpotCreateResult.Created, operation, reply: null);
        ValidateCreateFence(operation, snapshot, reservation.TargetDescriptor);
        if (
            snapshot.ReservedCreation is not { } pending
            || !string.Equals(
                pending.ReservationId,
                operation.Reservation.ReservationId,
                StringComparison.Ordinal
            )
        )
            throw Moving(operation.SpotId);
        if (closedAtReceipt is not null)
        {
            await authorityStore
                .AbortAsync(reservation, CancellationToken.None)
                .ConfigureAwait(false);
            throw closedAtReceipt;
        }
        if (
            !ZLinkUserSpotAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var authority)
            || authority.State != ZLinkUserSpotAuthorityState.Creating
            || snapshot.Allocation.State != ZLinkPlacementAllocationState.Reserved
            || authority.SpotId != operation.SpotId
            || !string.Equals(authority.StableType, operation.StableType, StringComparison.Ordinal)
            || authority.NodeRid != node.RoutingId
            || authority.NodeGeneration != node.MeshStatus().LifecycleGeneration
            || !string.Equals(authority.OwnerId, snapshot.OwnerId, StringComparison.Ordinal)
            || authority.OwnerLeaseGeneration != checked((ulong)snapshot.OwnerLeaseGeneration)
        )
        {
            await authorityStore
                .AbortAsync(reservation, CancellationToken.None)
                .ConfigureAwait(false);
            throw Protocol(operation.SpotId, "The pending authority payload is invalid.");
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

        PreparedReservedSpot? prepared = null;
        var abortedWhilePreparing = false;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (locationLifecycle is not null)
                await locationLifecycle
                    .WaitForExecutionTermAsync(creationTerm, cancellationToken)
                    .ConfigureAwait(false);
            if (!registration.SpotRelocations.TryGetValue(operation.StableType, out var factory))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.TypeMismatch,
                    $"User Spot type '{operation.StableType}' is not registered."
                );

            using var requestPayload = Message.From(application.Payload.Span);
            var request = ZLinkMessage.FromEnvelopePayload(
                application.ContentType,
                requestPayload,
                codecs
            );
            var preparation = catalog
                .PrepareReservedAsync(
                    factory.InstanceType,
                    operation.SpotId,
                    operation.Reservation.ObjectGeneration,
                    operation.Reservation.AuthorityOwnerGeneration,
                    request,
                    cancellationToken
                )
                .AsTask();
            try
            {
                await ((Task)preparation)
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                if (!preparation.IsCompleted)
                {
                    // Release the Store reservation while the callback drains.
                    await authorityStore
                        .AbortAsync(reservation, CancellationToken.None)
                        .ConfigureAwait(false);
                    abortedWhilePreparing = true;
                }
            }
            finally
            {
                prepared = await preparation.ConfigureAwait(false);
            }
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
                    CancellationToken.None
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
                    await authorityStore
                        .AbortAsync(reservation, CancellationToken.None)
                        .ConfigureAwait(false);
            }
            cancellationToken.ThrowIfCancellationRequested();
            throw;
        }
        if (prepared.Response is { Accepted: false } rejectedResponse)
        {
            await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
            var terminal = SuccessCreate(
                UserSpotCreateResult.Rejected,
                operation,
                rejectedResponse.Reply
            );
            return await CompleteAsync(
                    operation,
                    operationId,
                    reservation,
                    new ZLinkObjectCreationCompletion.Rejected(
                        Publication(operation, operationId, EncodeRejected(terminal.ReplyParts))
                    ),
                    CancellationToken.None
                )
                .ConfigureAwait(false);
        }

        var readyPayload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
            new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Ready,
                operation.StableType,
                operation.SpotId,
                snapshot.OwnerId,
                checked((ulong)snapshot.OwnerLeaseGeneration),
                registration.SpotNodeName,
                node.RoutingId,
                node.MeshStatus().LifecycleGeneration
            )
        );
        ZLinkObjectCommitResult.Committed? committed = null;
        ExceptionDispatchInfo? failure = null;
        var commitSubmitted = false;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (
                DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
                >= checked((long)operation.DeadlineUnixMs)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    $"User Spot '{operation.SpotId}' creation deadline elapsed before Ready commit.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            commitSubmitted = true;
            committed =
                await authorityStore
                    .CommitAsync(
                        reservation,
                        readyPayload,
                        DateTimeOffset.FromUnixTimeMilliseconds(
                            checked((long)operation.DeadlineUnixMs)
                        ),
                        CancellationToken.None
                    )
                    .ConfigureAwait(false) as ZLinkObjectCommitResult.Committed;
        }
        catch (Exception exception)
        {
            failure = ExceptionDispatchInfo.Capture(exception);
        }
        if (committed is not null)
            await ConcludeAsync(committed.Snapshot).ConfigureAwait(false);
        else if (!commitSubmitted)
        {
            await ZLinkCreationSettlement
                .AbortBeforeCommitAsync(
                    authorityStore,
                    reservation,
                    () => catalog.DiscardReservedAsync(prepared with { Admission = null }),
                    () => prepared.Admission?.Release()
                )
                .ConfigureAwait(false);
            failure?.Throw();
            throw Moving(operation.SpotId);
        }
        else
        {
            var settled = await catalog
                .Runtime.SettleCreationAsync(
                    authorityStore,
                    reservation,
                    operationId,
                    outcome => ConcludeAsync(outcome?.Committed)
                )
                .ConfigureAwait(false);
            if (settled.Terminal is { } retainedTerminal)
                return ReadTerminal(operation, retainedTerminal);
            if (settled.Committed is null)
            {
                failure?.Throw();
                throw Moving(operation.SpotId);
            }
        }

        return SuccessCreate(
            prepared.Existing ? UserSpotCreateResult.Existing : UserSpotCreateResult.Created,
            operation,
            prepared.Response?.Reply
        );

        async ValueTask ConcludeAsync(ZLinkAuthoritySnapshot? authority)
        {
            if (authority is null)
                await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
            else
                await catalog
                    .PublishReservedAsync(prepared, operation.StableType, authority)
                    .ConfigureAwait(false);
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
        CancellationToken cancellationToken
    ) =>
        CompleteAsync(
            operation,
            operationId,
            reservation,
            new ZLinkObjectCreationCompletion.Failed(
                Publication(operation, operationId, FailedEnvelope)
            ),
            cancellationToken
        );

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
        CancellationToken cancellationToken
    )
    {
        var result = await authorityStore
            .CompleteCreationAsync(reservation, completion, cancellationToken)
            .ConfigureAwait(false);
        var terminal = result switch
        {
            ZLinkObjectCreationCompleteResult.Rejected rejected => rejected.Terminal,
            ZLinkObjectCreationCompleteResult.Failed failed => failed.Terminal,
            ZLinkObjectCreationCompleteResult.AlreadyCompleted completed => completed.Terminal,
            _ => (
                await authorityStore
                    .ReadCreationTerminalAsync(operationId, CancellationToken.None)
                    .ConfigureAwait(false) as ZLinkCreationTerminalReadResult.Found
            )?.Record,
        };
        return terminal is null
            ? throw Moving(operation.SpotId)
            : ReadTerminal(operation, terminal);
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
        if (decoded.Creation?.Case3 is null)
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
                UserSpotCreateResult.Rejected,
                operation.SpotId,
                operation.Reservation.ObjectGeneration
            ),
            replyParts
        );
    }

    private UserSpotOperationTerminal SuccessCreate(
        UserSpotCreateResult result,
        UserSpotCreateOperation operation,
        ZLinkMessage? reply
    )
    {
        return new UserSpotOperationTerminal(
            RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified,
            new UserSpotCreateCompletion(
                result,
                operation.SpotId,
                operation.Reservation.ObjectGeneration
            ),
            EncodeReply(operation.Correlation, reply)
        );
    }

    private IReadOnlyList<ReadOnlyMemory<byte>>? EncodeReply(ulong correlation, ZLinkMessage? reply)
    {
        if (reply is null)
            return null;
        // The create callback already encoded the reply: only its header is written here.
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

    private static void ValidateCreateFence(
        UserSpotCreateOperation operation,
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
            || snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.UserSpot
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
                != new ZLinkCapacityVector(
                    0,
                    checked((int)fence.PendingCapacityDelta),
                    new ZLinkSpotTypeCapacityDelta(
                        ZLinkPlacementObjectKind.UserSpot,
                        operation.StableType,
                        checked((int)fence.PendingCapacityDelta)
                    )
                )
        )
            throw Moving(operation.SpotId);
    }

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
