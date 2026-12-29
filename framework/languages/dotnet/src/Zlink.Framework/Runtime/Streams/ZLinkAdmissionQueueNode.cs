using System.Text.Json;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkAdmissionQueueNode(
    ZLinkAdmissionQueueConfiguration configuration,
    ZLinkSpotNodeRuntime mesh,
    ZLinkLocationLifecycle location,
    IZLinkSpotClient client,
    ZLinkFrameworkComponentState state,
    ZLinkAuthenticationAdmission authentication,
    int localLimit
) : IAsyncDisposable
{
    private readonly ZLinkStateLane _lane = new();
    private readonly string _spotId = AdmissionQueueMessages.SpotId(configuration.MeshName);
    private readonly string _nodeRid = ZLinkAdmissionTicket.Encode(mesh.Node.RoutingId.ToBytes());
    private readonly SortedSet<ulong> _resolved = [];
    private readonly Dictionary<ulong, ulong> _held = [];
    private readonly HashSet<AdmissionSession> _used = [];
    private readonly HashSet<AdmissionSession> _ended = [];
    private const int MaxConcurrentEnqueues = 16;
    private readonly TimeProvider _clock = state.Registration.TimeProvider;
    private readonly TimeSpan _timeout = state.Registration.DefaultRequestTimeout;
    private readonly LinkedList<PendingEnqueue> _pending = new();
    private readonly Dictionary<AdmissionSession, PendingEnqueue> _bySession = [];

    // Ordered lane capture and a common timeout keep both waiter lists in deadline order.
    private readonly LinkedList<Waiter> _deadlines = new();
    private ITimer? _timer;
    private int _inFlight;
    private CancellationTokenRegistration _stopRegistration;
    private bool _stopRegistered;
    private bool _disposed;

    private sealed class PendingEnqueue(AdmissionSession session, AdmissionConnection connection)
    {
        internal AdmissionSession Session => session;
        internal AdmissionConnection Connection => connection;
        internal LinkedList<Waiter> Waiters { get; } = new();
        internal LinkedListNode<PendingEnqueue>? Position;
        internal CancellationTokenSource? Attempt;
    }

    private sealed class Waiter(
        PendingEnqueue pending,
        long arrival,
        CancellationToken token,
        CancellationToken sessionStop
    )
    {
        internal PendingEnqueue Pending => pending;
        internal long Arrival => arrival;
        internal CancellationToken Token => token;
        internal CancellationToken SessionStop => sessionStop;
        internal LinkedListNode<Waiter> Deadline = null!;
        internal LinkedListNode<Waiter> Member = null!;
        internal TaskCompletionSource<AdmissionDelivery> Reply { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private ulong _epoch;
    private ulong _lastKnownEpoch;
    private ulong _nextRequestSeq;
    private ulong _resolvedPrefix;

    internal const string TicketKey = ZlinkStreamHeaderCodec.AdmissionTicketName;
    internal const string EnqueueName = ZlinkStreamHeaderCodec.AdmissionEnqueueName;
    internal static ZlinkStreamMetadata QueueRequired { get; } =
        ZlinkStreamMetadata.Empty.With("$zlink.admission.queueRequired", "1");

    private ulong Generation => mesh.Node.MeshStatus().LifecycleGeneration;

    internal AdmissionConnection Connection(
        string streamName,
        RoutingId sessionRid,
        string? sessionId = null
    ) =>
        new(
            _nodeRid,
            Generation,
            streamName,
            ZLinkAdmissionTicket.Encode(sessionRid.ToBytes()),
            sessionId
        );

    internal ulong Verify(
        string? ticket,
        string streamName,
        RoutingId sessionRid,
        string? sessionId = null
    )
    {
        var epoch = Volatile.Read(ref _epoch);
        if (epoch == 0 || ticket is null)
            return 0;
        return configuration.Ticket.Verify(
            ticket,
            Connection(streamName, sessionRid, sessionId),
            epoch,
            state.Registration.TimeProvider.GetUtcNow().ToUnixTimeMilliseconds()
        )
            ? epoch
            : 0;
    }

    internal async ValueTask<AdmissionDelivery> EnqueueAsync(
        string streamName,
        RoutingId sessionRid,
        CancellationToken cancellationToken,
        CancellationToken sessionStop = default,
        string? sessionId = null
    )
    {
        if (Volatile.Read(ref _disposed))
            throw new OperationCanceledException(new CancellationToken(true));
        state.StopTokenSource.Token.ThrowIfCancellationRequested();
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            sessionStop,
            state.StopTokenSource.Token
        );
        var token = lifetime.Token;
        token.ThrowIfCancellationRequested();
        var waiter = await _lane
            .EnqueueOrderedAsync(
                _clock.GetTimestamp,
                arrival =>
                {
                    ThrowIfDisposed();
                    EnsureStopRegistered();
                    token.ThrowIfCancellationRequested();
                    state.StopTokenSource.Token.ThrowIfCancellationRequested();
                    var session = Session(streamName, sessionRid, sessionId);
                    if (!_bySession.TryGetValue(session, out var pending))
                    {
                        pending = new PendingEnqueue(
                            session,
                            Connection(streamName, sessionRid, sessionId)
                        );
                        _bySession.Add(session, pending);
                        pending.Position = _pending.AddLast(pending);
                    }

                    var caller = new Waiter(pending, arrival, token, sessionStop);
                    caller.Member = pending.Waiters.AddLast(caller);
                    caller.Deadline = _deadlines.AddLast(caller);
                    if (_deadlines.First == caller.Deadline)
                        ScheduleExpiry();
                    SubmitEnqueues();
                    return caller;
                }
            )
            .ConfigureAwait(false);
        using var registration = token.Register(() => _lane.TryPost(() => Cancel(waiter)));
        return await waiter.Reply.Task.ConfigureAwait(false);
    }

    private TimeSpan Remaining(Waiter waiter) => _timeout - _clock.GetElapsedTime(waiter.Arrival);

    private void EnsureStopRegistered()
    {
        if (_stopRegistered)
            return;

        _stopRegistration = state.StopTokenSource.Token.Register(() =>
            _lane.TryPost(CancelPendingEnqueues)
        );
        _stopRegistered = true;
    }

    private void ThrowIfDisposed()
    {
        if (Volatile.Read(ref _disposed))
            throw new OperationCanceledException(new CancellationToken(true));
    }

    private void ScheduleExpiry()
    {
        if (_deadlines.First is not { } head)
        {
            _timer?.Dispose();
            _timer = null;
            return;
        }

        var due = Remaining(head.Value);
        if (due < TimeSpan.Zero)
            due = TimeSpan.Zero;
        if (_timer is null)
            _timer = _clock.CreateTimer(
                _ => _lane.TryPost(Expire),
                null,
                due,
                Timeout.InfiniteTimeSpan
            );
        else
            _timer.Change(due, Timeout.InfiniteTimeSpan);
    }

    private void Expire()
    {
        var expired = new List<(Waiter Waiter, bool Canceled)>();
        while (_deadlines.First is { } head && Remaining(head.Value) <= TimeSpan.Zero)
        {
            var waiter = head.Value;
            Remove(waiter);
            expired.Add((waiter, waiter.Token.IsCancellationRequested));
        }
        ScheduleExpiry();
        foreach (var (waiter, canceled) in expired)
        {
            if (canceled)
                waiter.Reply.TrySetCanceled(waiter.Token);
            else
                waiter.Reply.TrySetException(
                    new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DeadlineExceeded,
                        "Admission enqueue timed out."
                    )
                );
        }
    }

    private void Cancel(Waiter waiter)
    {
        if (waiter.Deadline.List is null)
            return;
        Remove(waiter);
        ScheduleExpiry();
        waiter.Reply.TrySetCanceled(waiter.Token);
    }

    private void Remove(Waiter waiter)
    {
        _deadlines.Remove(waiter.Deadline);
        var pending = waiter.Pending;
        pending.Waiters.Remove(waiter.Member);
        if (pending.Waiters.Count != 0)
            return;

        _bySession.Remove(pending.Session);
        if (pending.Position is { } position)
            _pending.Remove(position);
        pending.Attempt?.Cancel();
    }

    private void SubmitEnqueues()
    {
        if (state.StopTokenSource.IsCancellationRequested)
        {
            CancelPendingEnqueues();
            return;
        }

        while (_inFlight < MaxConcurrentEnqueues && _pending.First is { } first)
        {
            var pending = first.Value;
            var latest = pending.Waiters.Last!.Value;
            if (latest.Token.IsCancellationRequested)
            {
                Cancel(latest);
                continue;
            }
            var remaining = Remaining(latest);
            if (remaining <= TimeSpan.Zero)
            {
                Expire();
                continue;
            }

            _pending.RemoveFirst();
            pending.Position = null;
            _inFlight++;
            pending.Attempt = CancellationTokenSource.CreateLinkedTokenSource(
                state.StopTokenSource.Token
            );
            _ = SubmitAsync(pending, latest.Arrival, remaining, pending.Attempt.Token);
        }
    }

    private void CancelPendingEnqueues()
    {
        _stopRegistration.Dispose();
        var canceled = new List<Waiter>();
        while (_deadlines.First is { } first)
        {
            var waiter = first.Value;
            Remove(waiter);
            canceled.Add(waiter);
        }
        ScheduleExpiry();
        foreach (var waiter in canceled)
            waiter.Reply.TrySetCanceled(state.StopTokenSource.Token);
    }

    public ValueTask DisposeAsync() =>
        _lane.RunAsync(() =>
        {
            if (_disposed)
                return;
            Volatile.Write(ref _disposed, true);
            CancelPendingEnqueues();
            _timer?.Dispose();
            _timer = null;
        });

    private async Task SubmitAsync(
        PendingEnqueue pending,
        long arrival,
        TimeSpan remaining,
        CancellationToken token
    )
    {
        AdmissionEnqueued? reply = null;
        Exception? failure = null;
        try
        {
            reply = await RequestAsync<AdmissionEnqueue, AdmissionEnqueued>(
                    new AdmissionEnqueue(pending.Connection),
                    token,
                    remaining
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
        {
            failure = error;
        }
        _lane.TryPost(() => Complete(pending, arrival, reply, failure));
    }

    private void Complete(
        PendingEnqueue pending,
        long arrival,
        AdmissionEnqueued? reply,
        Exception? failure
    )
    {
        _inFlight--;
        var attempt = pending.Attempt!;
        pending.Attempt = null;
        if (failure is not null && IsSpotRequestFailure(failure, attempt.Token))
            Volatile.Write(ref _epoch, 0);
        attempt.Dispose();

        if (_deadlines.First is { } head && Remaining(head.Value) <= TimeSpan.Zero)
            Expire();
        var timedOut =
            failure
            is TimeoutException
                or ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DeadlineExceeded };
        var callers = new List<Waiter>();
        while (pending.Waiters.First is { } first)
        {
            var waiter = first.Value;
            // A caller joining after submission can outlive this Spot request.
            if (timedOut && waiter.Arrival > arrival)
            {
                pending.Position = _pending.AddFirst(pending);
                break;
            }
            Remove(waiter);
            callers.Add(waiter);
        }
        ScheduleExpiry();
        foreach (var waiter in callers)
        {
            if (waiter.Token.IsCancellationRequested)
                waiter.Reply.TrySetCanceled(waiter.Token);
            else if (failure is not null)
                waiter.Reply.TrySetException(failure);
            else
                waiter.Reply.TrySetResult(reply!.Delivery);
        }
        SubmitEnqueues();
    }

    internal async ValueTask<PermitDecision> AdmitAsync(
        string streamName,
        RoutingId sessionRid,
        ulong epoch,
        CancellationToken cancellationToken,
        string? sessionId = null
    )
    {
        if (configuration.GlobalLimit is null)
            return new PermitDecision(true, false, 0);

        var owner = location.OwnerToken;
        if (!location.IsOwnerLeaseValid(owner))
            return default;

        var connection = Connection(streamName, sessionRid, sessionId);
        var sequence = await _lane.RunAsync(() => checked(++_nextRequestSeq)).ConfigureAwait(false);
        ulong permit = 0;
        try
        {
            var result = await RequestAsync<AdmissionPermitRequest, AdmissionPermitResult>(
                    new AdmissionPermitRequest(
                        _nodeRid,
                        connection.NodeLifecycleGeneration,
                        owner.OwnerId,
                        checked((ulong)owner.LeaseGeneration),
                        streamName,
                        connection.SessionRid,
                        epoch,
                        sequence,
                        sessionId
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
            permit = result.Granted ? result.PermitId.GetValueOrDefault() : 0;
            return result.Granted
                ? new PermitDecision(true, false, permit)
                : new PermitDecision(false, true, 0);
        }
        catch (Exception error) when (IsSpotRequestFailure(error, cancellationToken))
        {
            state.ErrorSink.ReportRuntimeTaskException("admission-queue-admit-permit", error);
            return default;
        }
        finally
        {
            await _lane
                .RunAsync(() =>
                {
                    if (permit != 0 && _lastKnownEpoch == epoch)
                        _held.Add(permit, epoch);
                    _resolved.Add(sequence);
                    while (_resolved.Remove(_resolvedPrefix + 1))
                        _resolvedPrefix++;
                })
                .ConfigureAwait(false);
        }
    }

    internal ValueTask UsedAsync(
        string streamName,
        RoutingId sessionRid,
        string? sessionId = null
    ) =>
        _lane.RunAsync(() =>
        {
            _used.Add(Session(streamName, sessionRid, sessionId));
        });

    internal ValueTask EndedAsync(
        string streamName,
        RoutingId sessionRid,
        CancellationToken sessionStop,
        string? sessionId = null
    ) =>
        _lane.RunAsync(() =>
        {
            var session = Session(streamName, sessionRid, sessionId);
            _ended.Add(session);
            if (_bySession.TryGetValue(session, out var pending))
                for (var waiter = pending.Waiters.First; waiter is { } current; )
                {
                    var next = current.Next;
                    if (current.Value.SessionStop == sessionStop)
                        Cancel(current.Value);
                    waiter = next;
                }
        });

    internal async ValueTask ReleaseAsync(ulong id)
    {
        if (id == 0 || !await _lane.RunAsync(() => _held.Remove(id)).ConfigureAwait(false))
            return;
        state.TaskRunner.RunDetached(
            "admission-queue-release-permit",
            async _ =>
            {
                await client
                    .SendToSpot(_spotId, new AdmissionPermitRelease(_nodeRid, Generation, id))
                    .InMesh(configuration.MeshName)
                    .InstanceSpot(AdmissionQueueMessages.SpotType)
                    .Async()
                    .ConfigureAwait(false);
            }
        );
    }

    internal async ValueTask ReportAsync(ZLinkTimerTick tick, CancellationToken cancellationToken)
    {
        var snapshot = await _lane
            .RunAsync(() =>
            {
                var report = new AdmissionReport(
                    _nodeRid,
                    Generation,
                    localLimit,
                    authentication.InFlight,
                    _used.ToArray(),
                    _ended.ToArray(),
                    _held.Keys.ToArray(),
                    _resolvedPrefix
                );
                _used.Clear();
                _ended.Clear();
                return report;
            })
            .ConfigureAwait(false);
        AdmissionReported result;
        try
        {
            result = await RequestAsync<AdmissionReport, AdmissionReported>(
                    snapshot,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception error) when (IsSpotRequestFailure(error, cancellationToken))
        {
            await _lane
                .RunAsync(() =>
                {
                    Volatile.Write(ref _epoch, 0);
                    _used.UnionWith(snapshot.UsedTickets);
                    _ended.UnionWith(snapshot.EndedSessions);
                })
                .ConfigureAwait(false);
            state.ErrorSink.ReportRuntimeTaskException("admission-queue-report", error);
            return;
        }

        await _lane
            .RunAsync(() =>
            {
                foreach (var (id, epoch) in _held)
                    if (epoch != result.Epoch)
                        _held.Remove(id);
                _lastKnownEpoch = result.Epoch;
                Volatile.Write(ref _epoch, result.Epoch);
            })
            .ConfigureAwait(false);
        foreach (var delivery in result.Deliveries)
            if (state.StreamNodes.TryGetValue(delivery.StreamName, out var stream))
                await stream
                    .DeliverAdmissionAsync(delivery, cancellationToken)
                    .ConfigureAwait(false);
    }

    internal static bool IsSpotRequestFailure(
        Exception error,
        CancellationToken cancellationToken
    ) =>
        error
            is ZLinkFrameworkException
                or ZlinkSubmitException
                or TimeoutException
                or JsonException
        || (error is OperationCanceledException && !cancellationToken.IsCancellationRequested);

    private async ValueTask<TReply> RequestAsync<TRequest, TReply>(
        TRequest request,
        CancellationToken cancellationToken,
        TimeSpan? timeout = null
    )
    {
        var call = client
            .RequestToSpot(_spotId, request)
            .InMesh(configuration.MeshName)
            .InstanceSpot(AdmissionQueueMessages.SpotType);
        if (timeout is { } remaining)
            call = call.Timeout(remaining);
        return await call.Async<TReply>(cancellationToken);
    }

    private static AdmissionSession Session(
        string streamName,
        RoutingId sessionRid,
        string sessionId
    ) => new(streamName, ZLinkAdmissionTicket.Encode(sessionRid.ToBytes()), sessionId);

    internal readonly record struct PermitDecision(bool Granted, bool QueueRequired, ulong Id);
}
