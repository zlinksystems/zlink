using System.Collections.Concurrent;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Messaging;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal sealed partial class ZLinkManagedMeshNode
{
    // Route loss is a failed Core terminal, distinct from a successful empty ACK.
    private static readonly IReadOnlyList<Message> RouteFailure = Array.AsReadOnly<Message>([]);

    internal static (RequestResult Result, uint FailureCode) ResolveReplyTerminal(
        IReadOnlyList<Message> parts,
        RequestResult result,
        uint failureCode
    )
    {
        if (!ReferenceEquals(parts, RouteFailure))
            return (result, failureCode);
        var failure = ZLinkRequestFailureMapper.TargetFailureReply(
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The bound session reply route closed before submission."
            )
        );
        return (failure.Result, (uint)failure.FailureCode);
    }

    private readonly ConcurrentDictionary<MeshOperationId, PendingBoundRequest> _boundRequests =
        new();

    internal sealed record PendingBoundRequest(
        MeshOperationId Operation,
        ulong Generation,
        ulong Sequence,
        Func<byte[]?, Exception?, ValueTask> Deliver,
        Func<Task>? ReserveReply,
        Action? ReleaseReplyReservation
    )
    {
        private enum ReplyReservationState
        {
            Active,
            Completed,
            Closed,
        }

        internal sealed class ReplyReservation(
            Action release,
            Action releaseCore,
            bool relocationRow
        )
        {
            private Action? _release = release;
            private Action? _releaseCore = releaseCore;
            internal bool RelocationRow { get; } = relocationRow;

            internal void Release() => Interlocked.Exchange(ref _release, null)?.Invoke();

            internal void ReleaseCore() => Interlocked.Exchange(ref _releaseCore, null)?.Invoke();
        }

        private readonly object _replyReservationLock = new();
        private readonly HashSet<ReplyReservation> _replyReservations = [];
        private ReplyReservationState _replyReservationState;
        internal CancellationTokenRegistration Registration { get; set; }

        internal async Task<ReplyReservation?> ReserveReplyAsync(
            bool relocationRow = false,
            CancellationToken cancellationToken = default
        )
        {
            Task? reservation;
            ReplyReservation? replyReservation = null;
            lock (_replyReservationLock)
            {
                if (
                    _replyReservationState == ReplyReservationState.Closed
                    || (_replyReservationState == ReplyReservationState.Completed && relocationRow)
                )
                    return null;
                if (ReserveReply is null)
                    return null;
                replyReservation = new ReplyReservation(
                    () => ReleaseReservation(replyReservation!),
                    ReleaseReplyReservation!,
                    relocationRow
                );
                _replyReservations.Add(replyReservation);
                try
                {
                    reservation = ReserveReply();
                }
                catch
                {
                    _replyReservations.Remove(replyReservation);
                    throw;
                }
            }
            try
            {
                await reservation!.WaitAsync(cancellationToken).ConfigureAwait(false);
                return replyReservation;
            }
            catch
            {
                replyReservation.Release();
                throw;
            }
        }

        private void ReleaseReservation(ReplyReservation reservation)
        {
            lock (_replyReservationLock)
            {
                if (!_replyReservations.Remove(reservation))
                    return;
            }
            reservation.ReleaseCore();
        }

        internal void ReleaseRelocationReplyReservations()
        {
            ReplyReservation[] reservations;
            lock (_replyReservationLock)
            {
                _replyReservationState = ReplyReservationState.Completed;
                reservations = _replyReservations
                    .Where(static item => item.RelocationRow)
                    .ToArray();
                foreach (var reservation in reservations)
                    _replyReservations.Remove(reservation);
            }
            foreach (var reservation in reservations)
                reservation.ReleaseCore();
        }

        internal void End(bool releaseReplyReservations)
        {
            if (!releaseReplyReservations)
                return;
            ReplyReservation[] reservations;
            lock (_replyReservationLock)
            {
                _replyReservationState = ReplyReservationState.Closed;
                reservations = [.. _replyReservations];
                _replyReservations.Clear();
            }
            foreach (var reservation in reservations)
                reservation.ReleaseCore();
        }
    }

    internal PendingBoundRequest RegisterBoundRequest(
        Pb.ActorRequest request,
        Func<byte[]?, Exception?, ValueTask> deliver,
        CancellationToken lifetime,
        Func<Task>? reserveReply = null,
        Action? releaseReplyReservation = null
    )
    {
        lifetime.ThrowIfCancellationRequested();
        var tail = request.BoundSessionTail!;
        var pending = new PendingBoundRequest(
            new(request.Operation.High, request.Operation.Low),
            tail.SourceBindingGeneration,
            tail.SourceSessionSequence,
            deliver,
            reserveReply,
            releaseReplyReservation
        );
        if (!_boundRequests.TryAdd(pending.Operation, pending))
            throw new InvalidOperationException("Duplicate bound session request.");

        // The Session owns the deadline, cancellation and disconnect lifetime.
        pending.Registration = lifetime.Register(() =>
            RemoveBoundRequest(pending, releaseReplyReservations: true)
        );
        if (!_boundRequests.ContainsKey(pending.Operation))
        {
            pending.Registration.Dispose();
            lifetime.ThrowIfCancellationRequested();
        }
        return pending;
    }

    internal bool RemoveBoundRequest(PendingBoundRequest pending, bool releaseReplyReservations)
    {
        if (
            !_boundRequests.TryRemove(
                new KeyValuePair<MeshOperationId, PendingBoundRequest>(pending.Operation, pending)
            )
        )
            return false;
        pending.Registration.Unregister();
        pending.End(releaseReplyReservations);
        return true;
    }

    internal async Task<Action?> ReserveBoundReplyAsync(
        MeshOperationId operation,
        CancellationToken cancellationToken
    )
    {
        if (!_boundRequests.TryGetValue(operation, out var pending))
            return null;
        if (
            await pending
                .ReserveReplyAsync(relocationRow: true, cancellationToken)
                .ConfigureAwait(false)
            is not { } reservation
        )
            return null;
        return reservation.Release;
    }

    internal PendingBoundRequest? MatchBoundReply(Pb.BoundSessionReply reply)
    {
        var operation = new MeshOperationId(reply.Operation.High, reply.Operation.Low);
        return
            _boundRequests.TryGetValue(operation, out var pending)
            && pending.Generation == reply.SourceBindingGeneration
            && pending.Sequence == reply.SourceSessionSequence
            ? pending
            : null;
    }

    private void ProcessBoundSessionReply(
        ref RawIngressOwnership ownership,
        RoutingId sourceRid,
        Pb.BoundSessionReply reply,
        ZLinkRecordView record
    )
    {
        if (MatchBoundReply(reply) is not { } pending)
            return;

        byte[]? frame = null;
        Exception? failure = null;
        if (reply.TerminalResult == Pb.RequestTerminalResult.Ok)
        {
            if (
                reply.PayloadDescriptor is not { } descriptor
                || !ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(descriptor)
                || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(
                    record,
                    out var payload
                )
                || payload.Count != 1
            )
            {
                RejectProtocolRecord(ownership.Receipt, sourceRid, 0);
                return;
            }
            frame = payload.GetSpan(0).ToArray();
        }
        else
            failure = new ZLinkRequestTerminalException(
                ZLinkServiceWireCodec.FromWireRequestResult(reply.TerminalResult),
                (int)reply.FailureCode
            );

        if (
            !RunRoutedOperation(async () =>
            {
                if (RemoveBoundRequest(pending, releaseReplyReservations: false))
                    try
                    {
                        await pending.Deliver(frame, failure).ConfigureAwait(false);
                    }
                    finally
                    {
                        pending.ReleaseRelocationReplyReservations();
                    }
            })
        )
            RemoveBoundRequest(pending, releaseReplyReservations: true);
    }

    // Keep the encoded record through ACK, including the interval between store polls.
    internal sealed class BindingRelay(
        BoundSessionOrderKey binding,
        Action? releaseReplyReservation = null
    ) : IDisposable
    {
        internal BoundSessionOrderKey Binding { get; } = binding;
        internal TaskCompletionSource Submitted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal RoutingId Target { get; set; }
        internal byte[] Record { get; set; } = [];
        internal CancellationToken Connection { get; set; }
        internal Action? Retire;
        private Action? _releaseReplyReservation = releaseReplyReservation;
        private int _finished;
        internal bool Finished => Volatile.Read(ref _finished) != 0;

        public void Dispose()
        {
            Interlocked.Exchange(ref _finished, 1);
            Submitted.TrySetResult();
            Interlocked.Exchange(ref Retire, null)?.Invoke();
            Interlocked.Exchange(ref _releaseReplyReservation, null)?.Invoke();
        }
    }

    private readonly Dictionary<BoundSessionOrderKey, List<BindingRelay>> _bindingRelays = new();

    private async Task SubmitRelayAsync(
        BindingRelay relay,
        RoutingId target,
        byte[] record,
        CancellationToken cancellationToken
    )
    {
        if (relay.Submitted.Task.IsCompleted)
        {
            // A store retry may have queued just as the old route ended. The
            // binding turn has already replayed this row if the connection changed.
            var lastSubmission = relay.Connection;
            await ScheduleBindingSubmissionAsync(
                    relay.Binding,
                    token =>
                        lastSubmission == relay.Connection
                            ? SendRelayAsync(relay, token)
                            : ValueTask.CompletedTask,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return;
        }

        // The first submit already owns the turn reserved by replay.
        relay.Target = target;
        relay.Record = record;
        await SendRelayAsync(relay, cancellationToken).ConfigureAwait(false);
        await (
            ScheduleRoutedOperation(() =>
            {
                if (!_bindingRelays.TryGetValue(relay.Binding, out var rows))
                    _bindingRelays.Add(relay.Binding, rows = []);
                rows.Add(relay);
                relay.Retire = () =>
                    RunRoutedOperation(() =>
                    {
                        if (rows.Remove(relay) && rows.Count == 0)
                            _bindingRelays.Remove(relay.Binding);
                        return Task.CompletedTask;
                    });
                relay.Submitted.TrySetResult();
                if (relay.Finished)
                    relay.Dispose();
                return Task.CompletedTask;
            }) ?? Task.FromException(BoundSessionSubmissionsClosed())
        ).ConfigureAwait(false);
    }

    private async ValueTask ReplayBindingRepliesAsync(
        BoundSessionOrderKey binding,
        CancellationToken token
    )
    {
        if (!_bindingRelays.TryGetValue(binding, out var rows))
            return;
        foreach (var row in rows.ToArray())
            if (!row.Finished && row.Connection.IsCancellationRequested)
                await SendRelayAsync(row, token);
    }

    private async ValueTask SendRelayAsync(BindingRelay row, CancellationToken token)
    {
        if (row.Finished)
            return;
        var peer = RequireDirectPeer(row.Target);
        using var connection = CancellationTokenSource.CreateLinkedTokenSource(
            token,
            peer.Connection
        );
        await SendRoutedRecordAsync(
            peer.PhysicalRoutingId,
            Message.From(row.Record),
            connection.Token
        );
        row.Connection = peer.Connection;
    }

    internal Task ScheduleBindingSubmissionAsync(
        BoundSessionOrderKey binding,
        Func<CancellationToken, ValueTask> submit,
        CancellationToken cancellationToken
    ) =>
        ScheduleRoutedOperation(() => InBindingOrderAsync(binding, submit, cancellationToken))
        ?? Task.FromException(BoundSessionSubmissionsClosed());

    internal SubmitResult SubmitBoundReply(
        RoutingId target,
        ulong ownerGeneration,
        string actorId,
        MeshOperationId operation,
        Pb.BoundSessionTail tail,
        Func<byte[]> buildFrame,
        Func<IReadOnlyList<Message>, SubmitResult> complete,
        CancellationToken cancellationToken
    )
    {
        var reply = new Pb.BoundSessionReply
        {
            Operation = new() { High = operation.High, Low = operation.Low },
            SourceBindingGeneration = tail.SourceBindingGeneration,
            SourceSessionSequence = tail.SourceSessionSequence,
        };
        var record = new Pb.ServiceRecord { BoundSessionReply = reply };
        Message wire;
        try
        {
            // Dispatch errors and application errors are complete STREAM frames.
            // Only a failure to produce the frame uses a failed wire terminal.
            var frame = buildFrame();
            reply.TerminalResult = Pb.RequestTerminalResult.Ok;
            reply.PayloadDescriptor = ZLinkServiceWireCodec.FrameworkMultipartDescriptor();
            IReadOnlyList<ReadOnlyMemory<byte>> parts = [frame];
            var head = ZLinkServiceWireCodec.EncodeApplicationRecord(
                record,
                ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts)
            );
            wire = EncodeMultipartRecord(head, parts);
        }
        catch (Exception error)
            when (error is ZLinkFrameworkException or ArgumentException or InvalidDataException)
        {
            var failure = ZLinkRequestFailureMapper.TargetFailureReply(error);
            reply.TerminalResult = ZLinkServiceWireCodec.ToWireRequestResult(failure.Result);
            reply.FailureCode = failure.FailureCode;
            reply.PayloadDescriptor = null;
            wire = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.WriteServiceHeadBytes(record)
            );
        }
        var peer = FindAdmittedDirectPeer(target, ownerGeneration);
        if (peer is not null && RunRoutedOperation(() => SubmitAsync(peer)))
            return SubmitResult.Ok;
        wire.Dispose();
        return FailRoute();

        SubmitResult FailRoute()
        {
            // The Core terminal is consumed even when its peer has disconnected.
            complete(RouteFailure);
            return SubmitResult.Ok;
        }

        async Task SubmitAsync(ZLinkMeshDirectPeer route)
        {
            try
            {
                await SubmitOrderedBoundSessionAsync(
                        route,
                        new BoundSessionOrderKey(
                            actorId,
                            target,
                            tail.SourceSessionRid.IsEmpty
                                ? default
                                : RoutingId.From(tail.SourceSessionRid.Span),
                            tail.SourceBindingGeneration
                        ),
                        wire,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (error
                        is ZlinkException
                            or ZLinkFrameworkException
                            or OperationCanceledException
                            or ObjectDisposedException
                )
            {
                FailRoute();
                return;
            }
            complete([]);
        }
    }

    internal ValueTask<SubmitResult> SubmitBoundReplyAsync(
        RoutingId target,
        ulong ownerGeneration,
        string actorId,
        MeshOperationId operation,
        Pb.BoundSessionTail tail,
        Func<byte[]> buildFrame,
        Func<IReadOnlyList<Message>, SubmitResult> complete,
        CancellationToken cancellationToken
    ) =>
        target == _routingId
            ? SubmitLocalBoundReplyAsync(
                ownerGeneration,
                actorId,
                operation,
                tail,
                buildFrame,
                complete,
                cancellationToken
            )
            : ValueTask.FromResult(
                SubmitBoundReply(
                    target,
                    ownerGeneration,
                    actorId,
                    operation,
                    tail,
                    buildFrame,
                    complete,
                    cancellationToken
                )
            );

    private async ValueTask<SubmitResult> SubmitLocalBoundReplyAsync(
        ulong ownerGeneration,
        string actorId,
        MeshOperationId operation,
        Pb.BoundSessionTail tail,
        Func<byte[]> buildFrame,
        Func<IReadOnlyList<Message>, SubmitResult> complete,
        CancellationToken cancellationToken
    )
    {
        if (ownerGeneration != _lifecycleGeneration)
        {
            complete(RouteFailure);
            return SubmitResult.Ok;
        }

        var reply = new Pb.BoundSessionReply
        {
            Operation = new() { High = operation.High, Low = operation.Low },
            SourceBindingGeneration = tail.SourceBindingGeneration,
            SourceSessionSequence = tail.SourceSessionSequence,
        };
        var pending = MatchBoundReply(reply);
        if (pending is null)
        {
            complete([]);
            return SubmitResult.Ok;
        }

        byte[]? frame = null;
        Exception? failure = null;
        try
        {
            frame = buildFrame();
        }
        catch (Exception error)
            when (error is ZLinkFrameworkException or ArgumentException or InvalidDataException)
        {
            var mapped = ZLinkRequestFailureMapper.TargetFailureReply(error);
            failure = ZLinkRequestFailureMapper.CreateCompletionException(
                mapped.Result,
                (int)mapped.FailureCode,
                "Bound-session reply"
            );
        }

        PendingBoundRequest.ReplyReservation? reservation = null;
        var completionStarted = false;
        try
        {
            reservation = await pending
                .ReserveReplyAsync(cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            if (reservation is null)
            {
                completionStarted = true;
                complete([]);
                return SubmitResult.Ok;
            }
            if (!RemoveBoundRequest(pending, releaseReplyReservations: false))
            {
                completionStarted = true;
                complete([]);
                return SubmitResult.Ok;
            }

            var delivery = pending.Deliver(frame, failure).AsTask();
            _ = FinishLocalBoundReplyDeliveryAsync(reservation, delivery);
            reservation = null;
            completionStarted = true;
            return complete([]);
        }
        catch (OperationCanceledException) when (!completionStarted)
        {
            complete(RouteFailure);
            return SubmitResult.Ok;
        }
        catch (Exception error)
            when (!completionStarted
                && error is ZlinkException or ZLinkFrameworkException or ObjectDisposedException
            )
        {
            complete(RouteFailure);
            return SubmitResult.Ok;
        }
        finally
        {
            reservation?.Release();
        }
    }

    private async Task FinishLocalBoundReplyDeliveryAsync(
        PendingBoundRequest.ReplyReservation reservation,
        Task delivery
    )
    {
        try
        {
            await delivery.ConfigureAwait(false);
        }
        catch (Exception error)
            when (error
                    is ZlinkException
                        or ZLinkFrameworkException
                        or OperationCanceledException
                        or ObjectDisposedException
            )
        {
            ZLinkFrameworkDebugLog.TaskFailure("bound-session-local-reply", error);
        }
        finally
        {
            reservation.Release();
        }
    }
}
