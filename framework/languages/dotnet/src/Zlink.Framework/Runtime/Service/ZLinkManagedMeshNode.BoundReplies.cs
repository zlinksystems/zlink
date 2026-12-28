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
        internal CancellationTokenRegistration Registration { get; set; }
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
        pending.Registration = lifetime.Register(() => RemoveBoundRequest(pending));
        if (!_boundRequests.ContainsKey(pending.Operation))
        {
            pending.Registration.Dispose();
            lifetime.ThrowIfCancellationRequested();
        }
        return pending;
    }

    internal bool RemoveBoundRequest(PendingBoundRequest pending)
    {
        if (
            !_boundRequests.TryRemove(
                new KeyValuePair<MeshOperationId, PendingBoundRequest>(pending.Operation, pending)
            )
        )
            return false;
        pending.Registration.Unregister();
        return true;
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
                if (RemoveBoundRequest(pending))
                    await pending.Deliver(frame, failure).ConfigureAwait(false);
            })
        )
            RemoveBoundRequest(pending);
    }

    // Keep the encoded record through ACK, including the interval between store polls.
    internal sealed class BindingRelay((string ActorId, ulong Generation) binding) : IDisposable
    {
        internal (string ActorId, ulong Generation) Binding { get; } = binding;
        internal TaskCompletionSource Submitted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal RoutingId Target { get; set; }
        internal byte[] Record { get; set; } = [];
        internal CancellationToken Connection { get; set; }
        internal Action? Retire;
        private int _finished;
        internal bool Finished => Volatile.Read(ref _finished) != 0;

        public void Dispose()
        {
            Interlocked.Exchange(ref _finished, 1);
            Submitted.TrySetResult();
            Interlocked.Exchange(ref Retire, null)?.Invoke();
        }
    }

    private readonly Dictionary<(string, ulong), List<BindingRelay>> _bindingRelays = new();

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
        (string ActorId, ulong Generation) binding,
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
        (string ActorId, ulong Generation) binding,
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
                        (actorId, tail.SourceBindingGeneration),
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
}
