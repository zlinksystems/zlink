using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkStreamSessionTable(
    IServiceProvider services,
    IZLinkBackendStreamSocket socket,
    Type? headerSessionType,
    ZLinkDrainAdmissionGate drainAdmission,
    string transport,
    TimeProvider timeProvider,
    bool actorDispatchEnabled,
    IZLinkRuntimeFailureReporter errorSink,
    ZLinkStreamNodeRegistration? livenessOptions = null,
    ZLinkStreamSessionLiveness.Reader? readerLiveness = null,
    ZLinkAdmissionQueueNode? admissionQueue = null,
    ZLinkConnectTokenVerificationRuntime? connectTokenVerification = null
)
{
    private const int EndedRoutingIdLimit = 4096;
    private readonly ZLinkStateLane _lane = new();
    private readonly Dictionary<RoutingId, ZLinkStreamSessionRuntime> _sessions = [];
    private HashSet<ZLinkStreamSessionRuntime.LivenessTimer> _dueLiveness = [];
    private readonly Dictionary<RoutingId, Admission> _admissions = [];
    private readonly LinkedList<RoutingId> _waiting = [];
    private readonly LinkedList<RoutingId> _confirming = [];
    private ITimer? _timer;
    private IZLinkBackendSocketPoller? _monitorPoller;
    private int _expiryDue;
    private readonly HashSet<RoutingId> _ended = [];
    private readonly Queue<RoutingId> _endedOrder = [];
    private CancellationToken? _rejectionCancellationToken;
    private bool _stopping;

    public ValueTask<bool> IsStoppingAsync() => _lane.RunAsync(() => _stopping);

    internal ValueTask<ZLinkStreamSessionRuntime[]> SnapshotSessionsAsync() =>
        _lane.RunAsync(() => _sessions.Values.ToArray());

    public ValueTask<int> GetCountAsync() => _lane.RunAsync(() => _sessions.Count);

    public ValueTask<(int TotalCount, string[] SampleIds)> SnapshotPendingSessionsAsync(
        int maxSampleCount = 16
    ) =>
        _lane.RunAsync(() =>
        {
            var total = _sessions.Count + _admissions.Keys.Count(id => !_sessions.ContainsKey(id));
            if (total == 0)
                return (0, Array.Empty<string>());
            var samples = new List<string>(Math.Min(total, maxSampleCount));
            foreach (var session in _sessions.Values)
            {
                if (samples.Count >= maxSampleCount)
                    break;
                samples.Add(session.Stream.SessionId);
            }
            foreach (var routingId in _admissions.Keys)
            {
                if (samples.Count >= maxSampleCount)
                    break;
                if (_sessions.ContainsKey(routingId))
                    continue;
                samples.Add(routingId.ToHex());
            }
            return (total, samples.ToArray());
        });

    public ValueTask<ZLinkStreamSessionRuntime[]> StopAsync() => _lane.RunAsync(StopCore);

    public ValueTask SealAdmissionAsync(CancellationToken cancellationToken) =>
        _lane.RunAsync(() =>
        {
            _rejectionCancellationToken = cancellationToken;
            ClearAdmissions();
        });

    public async ValueTask RequestStopAsync()
    {
        var sessions = await _lane
            .RunAsync(() =>
            {
                _stopping = true;
                ClearAdmissions();
                return _sessions.Values.ToArray();
            })
            .ConfigureAwait(false);
        foreach (var session in sessions)
            session.RequestStop();
    }

    // Reserve on the monitor turn. A slow constructor must not delay the Ready
    // decision for the next connection, or hide a disconnect from its own admission.
    internal ValueTask<Admission?> ReadyAsync(RoutingId id) =>
        _lane.RunAsync<Admission?>(() =>
        {
            if (_stopping || _ended.Contains(id) || _sessions.ContainsKey(id))
                return null;
            if (!_admissions.TryGetValue(id, out var admission))
                _admissions.Add(id, admission = new Admission());
            else if (admission.Ready)
                return null;
            CancelDeadline(admission);
            admission.Ready = true;
            return admission;
        });

    internal async ValueTask<ZLinkStreamSessionRuntime?> CreateAsync(
        RoutingId id,
        Admission admission,
        CancellationToken cancellationToken
    )
    {
        var reject = await _lane
            .RunAsync(() =>
            {
                if (_admissions.GetValueOrDefault(id) != admission)
                    return (bool?)null;
                if (!Sealed)
                    return false;
                EndAdmission(id);
                return true;
            })
            .ConfigureAwait(false);
        if (reject is null)
            return null;
        if (reject.Value)
        {
            await RejectNewSessionAsync(id, _rejectionCancellationToken ?? cancellationToken)
                .ConfigureAwait(false);
            return null;
        }

        var session = await TryCreateSessionAsync(id, admission, cancellationToken)
            .ConfigureAwait(false);
        if (session is null)
            return null;
        var published = await _lane
            .RunAsync(() =>
            {
                if (_admissions.GetValueOrDefault(id) != admission)
                    return false;
                if (Sealed)
                {
                    EndAdmission(id);
                    return false;
                }
                _sessions.Add(id, session);
                readerLiveness?.ConnectionsChanged(_sessions.Count);
                return true;
            })
            .ConfigureAwait(false);
        if (published)
            return session;
        await session.DisposeUncommittedAsync().ConfigureAwait(false);
        return null;
    }

    private async ValueTask<ZLinkStreamSessionRuntime?> TryCreateSessionAsync(
        RoutingId routingId,
        Admission admission,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await ZLinkStreamSessionRuntime
                .CreateAsync(
                    services,
                    socket,
                    routingId,
                    headerSessionType,
                    Remove,
                    transport,
                    timeProvider,
                    actorDispatchEnabled,
                    requireConnectionReady: true,
                    livenessOptions: livenessOptions,
                    readerLiveness: readerLiveness,
                    markLivenessDue: readerLiveness is null ? null : MarkLivenessDue,
                    admissionQueue: admissionQueue,
                    connectTokenVerification: connectTokenVerification
                )
                .ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            var notify = await _lane
                .RunAsync(() =>
                {
                    if (_admissions.GetValueOrDefault(routingId) != admission)
                        return false;
                    EndAdmission(routingId);
                    RememberEnded(routingId);
                    return !Sealed;
                })
                .ConfigureAwait(false);
            await RejectFailedCreationAsync(
                    routingId,
                    admission.FirstHeader,
                    failure,
                    notify,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return null;
        }
    }

    private async ValueTask RejectFailedCreationAsync(
        RoutingId routingId,
        ZlinkStreamHeader? firstPacket,
        Exception failure,
        bool notify,
        CancellationToken cancellationToken
    )
    {
        const string diagnostic = "STREAM session creation failed.";
        var flow = services.GetRequiredService<ZLinkFrameworkRuntime>().Flow;
        try
        {
            flow.LogDiagnostic(
                LogLevel.Error,
                failure,
                "STREAM session creation failed for node {NodeName}, session type {SessionType}, peer {PeerRoutingId}.",
                livenessOptions?.StreamNodeName,
                headerSessionType?.FullName,
                routingId
            );
            if (!notify)
                return;
            if (firstPacket is { } packet)
            {
                using var scope = ZLinkFlowContext.Enter(
                    packet.FlowId,
                    packet.FlowOrigin is { } origin
                        ? ZLinkStreamHeaderCodec.ToFrameworkOrigin(origin)
                        : null,
                    flow.CaptureEnabled,
                    ZLinkFlowOrigin.Inbound
                );
                if (flow.DispatchErrorsEnabled)
                    flow.TraceDispatchError(
                        new ZLinkDispatchFailure(
                            ZLinkDispatchErrorSurface.StreamSession,
                            packet.RequestSeq.HasValue
                                ? ZLinkDispatchMessageKind.Request
                                : ZLinkDispatchMessageKind.Send,
                            ZLinkDispatchErrorReason.SessionCreationFailed,
                            packet.RequestSeq.HasValue
                                ? ZLinkDispatchErrorAction.ReplyError
                                : ZLinkDispatchErrorAction.Drop,
                            packet.Name,
                            CorrelationId: packet.CorrelationId,
                            Exception: failure,
                            StreamSessionId: routingId.ToHex()
                        )
                    );
                if (packet.RequestSeq.HasValue)
                {
                    var reply = ZLinkActorReply.FromError(
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.InternalFailure,
                            diagnostic
                        )
                    );
                    await socket
                        .SendAsync(
                            routingId,
                            Message.From(reply.ToFrame(packet)),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }
            }
        }
        catch (Exception replyFailure)
        {
            errorSink.ReportRuntimeTaskException(nameof(RejectFailedCreationAsync), replyFailure);
        }

        if (!notify)
            return;
        await CloseRejectedSessionAsync(
                routingId,
                ZlinkStreamSessionClosingCodec.EncodeTransportError(diagnostic),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public ValueTask<ZLinkStreamSessionRuntime?> TryGetAsync(RoutingId routingId) =>
        _lane.RunAsync(() => _sessions.GetValueOrDefault(routingId));

    private bool Sealed =>
        _stopping || _rejectionCancellationToken.HasValue || drainAdmission.IsSealedOrShuttingDown;

    internal ValueTask<PacketAdmission> AdmitAsync(
        RoutingId id,
        ZLinkStreamInboundFrame frame,
        long receivedAt
    ) =>
        _lane.RunAsync<PacketAdmission>(() =>
        {
            frame.ApplicationJobAdmission?.MarkQueued();
            if (_stopping || _ended.Contains(id))
                return new(null, false);
            if (!_admissions.TryGetValue(id, out var admission))
            {
                if (_sessions.TryGetValue(id, out var session))
                    return new(session, false);
                if (Sealed)
                    return new(null, false, true);
                _admissions.Add(id, admission = new Admission());
                admission.ReceivedAt = receivedAt;
                admission.Deadline = _waiting.AddLast(id);
                if (_waiting.Count == 1)
                    ArmTimer();
            }
            admission.Enqueue(frame);
            return new(null, true);
        });

    // Keep the admission installed while a batch is being transferred. Only
    // observing an empty queue and publishing the fast path are atomic.
    internal ValueTask<ZLinkStreamInboundFrame?> TakeBatchAsync(
        RoutingId id,
        Admission admission
    ) =>
        _lane.RunAsync<ZLinkStreamInboundFrame?>(() =>
        {
            if (_admissions.GetValueOrDefault(id) != admission)
                return null;
            var batch = admission.Take();
            if (batch is null)
                _admissions.Remove(id);
            return batch;
        });

    public ValueTask<ZLinkStreamSessionRuntime?> RecordDisconnectAsync(RoutingId? routingId) =>
        _lane.RunAsync(() =>
        {
            if (routingId is not RoutingId id)
                return null;
            EndAdmission(id);
            RememberEnded(id);
            return _sessions.GetValueOrDefault(id);
        });

    internal void AttachMonitor(IZLinkBackendSocketPoller poller)
    {
        Volatile.Write(ref _monitorPoller, poller);
        if (ExpiryDue)
            poller.Wake();
    }

    internal bool ExpiryDue => Volatile.Read(ref _expiryDue) != 0;

    private void ArmTimer()
    {
        if (_waiting.First is not { } first)
        {
            _timer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            return;
        }
        var delay =
            livenessOptions!.HeartbeatTimeout
            - timeProvider.GetElapsedTime(_admissions[first.Value].ReceivedAt);
        _timer ??= timeProvider.CreateTimer(
            _ =>
            {
                Volatile.Write(ref _expiryDue, 1);
                Volatile.Read(ref _monitorPoller)?.Wake();
            },
            null,
            Timeout.InfiniteTimeSpan,
            Timeout.InfiniteTimeSpan
        );
        _timer.Change(delay > TimeSpan.Zero ? delay : TimeSpan.Zero, Timeout.InfiniteTimeSpan);
    }

    internal ValueTask<TimeSpan> TimeUntilConfirmationAsync() =>
        _lane.RunAsync(() =>
            _confirming.First is { } first
                ? livenessOptions!.HeartbeatTimeout
                    - timeProvider.GetElapsedTime(_admissions[first.Value].DecisionStarted)
                : TimeSpan.MaxValue
        );

    // Only the monitor starts decisions, immediately before reading. An empty
    // read covers those decisions even if more deadlines have since elapsed.
    internal ValueTask<List<RoutingId>?> ExpireAsync(bool empty) =>
        _lane.RunAsync<List<RoutingId>?>(() =>
        {
            var cut = timeProvider.GetTimestamp();
            var timeout = livenessOptions!.HeartbeatTimeout;
            while (!empty && _waiting.First is { } next)
            {
                var admission = _admissions[next.Value];
                if (timeProvider.GetElapsedTime(admission.ReceivedAt, cut) < timeout)
                    break;
                _waiting.RemoveFirst();
                admission.DecisionStarted = cut;
                _confirming.AddLast(next);
            }
            List<RoutingId>? expired = null;
            while (_confirming.First is { } first)
            {
                var id = first.Value;
                var admission = _admissions[id];
                if (!empty && timeProvider.GetElapsedTime(admission.DecisionStarted, cut) < timeout)
                    break;
                EndAdmission(id);
                RememberEnded(id);
                (expired ??= []).Add(id);
            }
            if (_confirming.Count == 0)
            {
                Volatile.Write(ref _expiryDue, 0);
                ArmTimer();
            }
            return expired;
        });

    private void CancelDeadline(Admission admission)
    {
        if (admission.Deadline is not { } node)
            return;
        var first = node == _waiting.First;
        node.List!.Remove(node);
        admission.Deadline = null;
        if (first)
            ArmTimer();
    }

    private void EndAdmission(RoutingId id)
    {
        if (!_admissions.Remove(id, out var admission))
            return;
        CancelDeadline(admission);
        admission.Discard();
    }

    private void ClearAdmissions()
    {
        _timer?.Dispose();
        _timer = null;
        _waiting.Clear();
        _confirming.Clear();
        foreach (var admission in _admissions.Values)
            admission.Discard();
        _admissions.Clear();
    }

    private void MarkLivenessDue(ZLinkStreamSessionRuntime.LivenessTimer timer) =>
        _lane.TryPost(
            due =>
            {
                if (_stopping)
                    return;
                _dueLiveness.Add(due);
                readerLiveness!.Wake();
            },
            timer
        );

    public ValueTask<ZLinkStreamSessionRuntime.LivenessTimer[]> TakeDueLivenessAsync(
        bool resumed
    ) =>
        _lane.RunAsync(() =>
        {
            readerLiveness!.TakeWake();
            readerLiveness.Collect(_dueLiveness, resumed);
            var due = _dueLiveness.ToArray();
            _dueLiveness = [];
            return due;
        });

    public async ValueTask<bool> DrainSessionsAsync(CancellationToken cancellationToken)
    {
        var sessions = await _lane
            .RunAsync(() =>
            {
                _rejectionCancellationToken = cancellationToken;
                ClearAdmissions();
                return _sessions.Values.ToArray();
            })
            .ConfigureAwait(false);

        var allClosed = true;
        var failures = new List<Exception>();
        const int maximumConcurrency = 16;
        for (var offset = 0; offset < sessions.Length; offset += maximumConcurrency)
        {
            var count = Math.Min(maximumConcurrency, sessions.Length - offset);
            var closes = new Task<bool>[count];
            for (var index = 0; index < count; index++)
                closes[index] = sessions[offset + index]
                    .CloseForDrainAsync(cancellationToken)
                    .AsTask();
            var results = await Task.WhenAll(closes).ConfigureAwait(false);
            for (var index = 0; index < results.Length; index++)
            {
                if (results[index])
                    continue;
                allClosed = false;
                if (sessions[offset + index].TerminalFailure is { } failure)
                    failures.Add(failure);
            }
        }
        if (failures.Count > 0 && !cancellationToken.IsCancellationRequested)
            throw new ZLinkDrainForceException(ZLinkDrainForceReason.TeardownFailed, failures);
        return allClosed;
    }

    public async ValueTask ForceStopSessionsAsync(CancellationToken cancellationToken)
    {
        var sessions = await _lane
            .RunAsync(() =>
            {
                _rejectionCancellationToken = cancellationToken;
                ClearAdmissions();
                return _sessions.Values.ToArray();
            })
            .ConfigureAwait(false);

        await Task.WhenAll(
                sessions.Select(session =>
                    session.RequestForceStopForDrainAsync(cancellationToken).AsTask()
                )
            )
            .ConfigureAwait(false);
    }

    private void Remove(string sessionId)
    {
        var routingId = RoutingId.FromHex(sessionId);
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_sessions.Remove(routingId))
                    readerLiveness?.ConnectionsChanged(_sessions.Count);
            })
        );
    }

    private ZLinkStreamSessionRuntime[] StopCore()
    {
        _stopping = true;
        ClearAdmissions();
        _dueLiveness.Clear();
        readerLiveness?.Stop();
        var sessions = _sessions.Values.ToArray();
        _sessions.Clear();
        _ended.Clear();
        _endedOrder.Clear();
        return sessions;
    }

    private void RememberEnded(RoutingId routingId)
    {
        if (!_ended.Add(routingId))
            return;
        if (_endedOrder.Count == EndedRoutingIdLimit)
            _ended.Remove(_endedOrder.Dequeue());
        _endedOrder.Enqueue(routingId);
    }

    internal sealed class Admission
    {
        internal bool Ready;
        internal long ReceivedAt;
        internal long DecisionStarted;
        internal LinkedListNode<RoutingId>? Deadline;
        internal ZlinkStreamHeader? FirstHeader;
        private ZLinkStreamInboundFrame? _first;
        private ZLinkStreamInboundFrame? _last;

        internal void Enqueue(ZLinkStreamInboundFrame frame)
        {
            FirstHeader ??= frame.Decoded;
            if (_last is null)
                _first = frame;
            else
                _last.Next = frame;
            _last = frame;
        }

        internal ZLinkStreamInboundFrame? Take()
        {
            var first = _first;
            _first = _last = null;
            return first;
        }

        internal void Discard()
        {
            for (var frame = Take(); frame is not null; frame = frame.Next)
                frame.Dispose();
        }
    }

    internal ValueTask RejectNewSessionAsync(
        RoutingId routingId,
        CancellationToken cancellationToken
    ) =>
        CloseRejectedSessionAsync(
            routingId,
            ZlinkStreamSessionClosingCodec.EncodeServerDrain(),
            cancellationToken
        );

    private async ValueTask CloseRejectedSessionAsync(
        RoutingId routingId,
        byte[] payload,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await ZLinkStreamFrameWriter
                .WriteAsync(
                    (message, token) => socket.SendAsync(routingId, message, token),
                    ZlinkStreamSessionClosingCodec.CreateHeader(),
                    payload,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            errorSink.ReportRuntimeTaskException(nameof(CloseRejectedSessionAsync), failure);
        }
        finally
        {
            socket.DisconnectPeer(routingId);
        }
    }

    internal readonly record struct PacketAdmission(
        ZLinkStreamSessionRuntime? Session,
        bool Queued,
        bool Reject = false
    );
}
