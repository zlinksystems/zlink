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
    private const int RejectedCreationLimit = 4096;
    private const int DisconnectedRoutingIdLimit = 4096;
    private readonly ZLinkStateLane _lane = new();
    private readonly Dictionary<RoutingId, ZLinkStreamSessionRuntime> _sessions = [];
    private readonly HashSet<ZLinkStreamSessionRuntime> _retiredSessions = [];
    private HashSet<ZLinkStreamSessionRuntime.LivenessTimer> _dueLiveness = [];
    private readonly Dictionary<
        RoutingId,
        TaskCompletionSource<ZLinkStreamSessionRuntime?>
    > _sessionCreations = [];

    // Packets of a connection that wait in the shared session ingress queue. Disconnect advances
    // the generation so work admitted for the old connection cannot attach to a same-RID session.
    private readonly Dictionary<RoutingId, QueuedPacketState> _queuedPackets = [];
    private readonly Dictionary<
        RoutingId,
        TaskCompletionSource<ZLinkStreamSessionRuntime?>
    > _rejectedCreations = [];
    private readonly Queue<(
        RoutingId RoutingId,
        TaskCompletionSource<ZLinkStreamSessionRuntime?> Creation
    )> _rejectedCreationOrder = new();
    private readonly Dictionary<RoutingId, LinkedListNode<RoutingId>> _disconnected = [];
    private readonly LinkedList<RoutingId> _disconnectedOrder = [];
    private CancellationToken? _rejectionCancellationToken;
    private bool _stopping;

    public ValueTask<bool> IsStoppingAsync() => _lane.RunAsync(() => _stopping);

    public ValueTask<int> GetCountAsync() => _lane.RunAsync(() => _sessions.Count);

    public ValueTask<(int TotalCount, string[] SampleIds)> SnapshotPendingSessionsAsync(
        int maxSampleCount = 16
    ) =>
        _lane.RunAsync(() =>
        {
            var total = _sessions.Count + _retiredSessions.Count + _sessionCreations.Count;
            if (total == 0)
                return (0, Array.Empty<string>());
            var samples = new List<string>(Math.Min(total, maxSampleCount));
            foreach (var session in _sessions.Values)
            {
                if (samples.Count >= maxSampleCount)
                    break;
                samples.Add(session.Stream.SessionId);
            }
            foreach (var session in _retiredSessions)
            {
                if (samples.Count >= maxSampleCount)
                    break;
                samples.Add(session.Stream.SessionId);
            }
            foreach (var routingId in _sessionCreations.Keys)
            {
                if (samples.Count >= maxSampleCount)
                    break;
                samples.Add(routingId.ToHex());
            }
            return (total, samples.ToArray());
        });

    public ValueTask<ZLinkStreamSessionRuntime[]> StopAsync() => _lane.RunAsync(StopCore);

    public ValueTask SealAdmissionAsync(CancellationToken cancellationToken) =>
        _lane.RunAsync(() =>
        {
            _rejectionCancellationToken = cancellationToken;
        });

    public async ValueTask RequestStopAsync()
    {
        var sessions = await _lane
            .RunAsync(() => _sessions.Values.Concat(_retiredSessions).ToArray())
            .ConfigureAwait(false);
        foreach (var session in sessions)
            session.RequestStop();
    }

    public async ValueTask<ZLinkStreamSessionRuntime?> GetOrCreateAsync(
        RoutingId routingId,
        CancellationToken cancellationToken,
        ZlinkStreamHeader? firstPacket = null,
        long? queuedPacketGeneration = null
    )
    {
        var admission = await _lane
            .RunAsync(() =>
                PrepareGetOrCreate(routingId, cancellationToken, queuedPacketGeneration)
            )
            .ConfigureAwait(false);
        if (admission.Existing is { } existing)
            return existing;
        if (admission.Stopped)
            return null;
        if (admission.StalePacket)
            return null;
        if (admission.Reject)
        {
            await RejectNewSessionAsync(routingId, admission.RejectionCancellationToken)
                .ConfigureAwait(false);
            return null;
        }

        if (admission.Creator)
        {
            try
            {
                var created = await TryCreateSessionAsync(
                        routingId,
                        admission.Creation!,
                        firstPacket,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (created is null)
                {
                    await _lane
                        .RunAsync(() =>
                        {
                            if (
                                _sessionCreations.TryGetValue(routingId, out var active)
                                && ReferenceEquals(active, admission.Creation)
                            )
                                _sessionCreations.Remove(routingId);
                        })
                        .ConfigureAwait(false);
                    admission.Creation!.TrySetResult(null);
                    return null;
                }
                var completion = await _lane
                    .RunAsync(() =>
                        CompleteCreation(routingId, admission.Creation!, created, cancellationToken)
                    )
                    .ConfigureAwait(false);

                if (completion.DisposeCreated)
                    await created.DisposeUncommittedAsync().ConfigureAwait(false);
                if (completion.RejectCreated)
                    await RejectNewSessionAsync(routingId, completion.RejectionCancellationToken)
                        .ConfigureAwait(false);
                admission.Creation!.TrySetResult(completion.Result);
            }
            catch (Exception exception)
            {
                await _lane
                    .RunAsync(() =>
                    {
                        if (
                            _sessionCreations.TryGetValue(routingId, out var active)
                            && ReferenceEquals(active, admission.Creation)
                        )
                            _sessionCreations.Remove(routingId);
                    })
                    .ConfigureAwait(false);
                admission.Creation!.TrySetException(exception);
            }
        }

        return await admission.Creation!.Task.ConfigureAwait(false);
    }

    private async ValueTask<ZLinkStreamSessionRuntime?> TryCreateSessionAsync(
        RoutingId routingId,
        TaskCompletionSource<ZLinkStreamSessionRuntime?> creation,
        ZlinkStreamHeader? firstPacket,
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
            var registered = await _lane
                .RunAsync(() =>
                {
                    if (!OwnsCreation(routingId, creation))
                        return false;
                    _rejectedCreations[routingId] = creation;
                    if (_rejectedCreationOrder.Count == RejectedCreationLimit)
                    {
                        var oldest = _rejectedCreationOrder.Dequeue();
                        if (
                            _rejectedCreations.TryGetValue(oldest.RoutingId, out var rejected)
                            && ReferenceEquals(rejected, oldest.Creation)
                        )
                            _rejectedCreations.Remove(oldest.RoutingId);
                    }
                    _rejectedCreationOrder.Enqueue((routingId, creation));
                    return true;
                })
                .ConfigureAwait(false);
            if (!registered)
                return null;

            try
            {
                await RejectFailedCreationAsync(
                        routingId,
                        creation,
                        firstPacket,
                        failure,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            finally
            {
                await _lane
                    .RunAsync(() =>
                    {
                        if (!OwnsCreation(routingId, creation))
                            return;
                        _sessionCreations.Remove(routingId);
                    })
                    .ConfigureAwait(false);
            }
            return null;
        }
    }

    private async ValueTask RejectFailedCreationAsync(
        RoutingId routingId,
        TaskCompletionSource<ZLinkStreamSessionRuntime?> creation,
        ZlinkStreamHeader? firstPacket,
        Exception failure,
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
                if (
                    packet.RequestSeq.HasValue
                    && await OwnsCreationAsync(routingId, creation).ConfigureAwait(false)
                )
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

        if (await OwnsCreationAsync(routingId, creation).ConfigureAwait(false))
            await CloseRejectedSessionAsync(
                    routingId,
                    ZlinkStreamSessionClosingCodec.EncodeTransportError(diagnostic),
                    cancellationToken
                )
                .ConfigureAwait(false);
    }

    public ValueTask<ZLinkStreamSessionRuntime?> TryGetAsync(RoutingId routingId) =>
        _lane.RunAsync(() => _sessions.GetValueOrDefault(routingId));

    /// <summary>
    /// Returns the session that can take the packet now. Otherwise counts the packet as queued
    /// and returns null: the caller posts it to the session ingress queue and ends the count with
    /// <see cref="CompleteQueuedPacketAsync"/>. While one packet of a connection is queued, the
    /// next ones queue behind it, even when the session already exists.
    /// </summary>
    public ValueTask<PacketAdmission> TryGetOrQueuePacketAsync(RoutingId routingId) =>
        _lane.RunAsync(() =>
        {
            if (_disconnected.ContainsKey(routingId) || _rejectedCreations.ContainsKey(routingId))
                return PacketAdmission.Rejected;
            var queued = _queuedPackets.GetValueOrDefault(routingId);
            if (
                (queued is null || queued.Count == 0)
                && _sessions.TryGetValue(routingId, out var session)
            )
                return new(session, true);
            if (queued is null)
                _queuedPackets.Add(routingId, queued = new QueuedPacketState());
            queued.Count++;
            return new(null, true, queued.Generation);
        });

    public ValueTask ObserveConnectionReadyAsync(RoutingId routingId) =>
        _lane.RunAsync(() =>
        {
            if (ClearDisconnected(routingId))
                _rejectedCreations.Remove(routingId);
        });

    public ValueTask<ZLinkStreamSessionRuntime?> RetireDisconnectedAsync(RoutingId? routingId) =>
        _lane.RunAsync(() =>
        {
            if (routingId is not RoutingId disconnectedRoutingId)
                return null;
            RememberDisconnected(disconnectedRoutingId);
            if (_queuedPackets.TryGetValue(disconnectedRoutingId, out var queued))
                queued.Generation++;
            _sessionCreations.Remove(disconnectedRoutingId);
            if (!_sessions.Remove(disconnectedRoutingId, out var session))
                return null;
            _retiredSessions.Add(session);
            readerLiveness?.ConnectionsChanged(_sessions.Count);
            return session;
        });

    public ValueTask CompleteQueuedPacketAsync(RoutingId routingId) =>
        _lane.RunAsync(() =>
        {
            var queued = _queuedPackets[routingId];
            if (queued.Count == 1)
                _queuedPackets.Remove(routingId);
            else
                queued.Count--;
        });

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
                return _sessions.Values.Concat(_retiredSessions).ToArray();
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
                return _sessions.Values.Concat(_retiredSessions).ToArray();
            })
            .ConfigureAwait(false);

        await Task.WhenAll(
                sessions.Select(session =>
                    session.RequestForceStopForDrainAsync(cancellationToken).AsTask()
                )
            )
            .ConfigureAwait(false);
    }

    private void Remove(ZLinkStreamSessionRuntime session)
    {
        var routingId = session.Stream.RoutingId!.Value;
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                _retiredSessions.Remove(session);
                if (
                    _sessions.TryGetValue(routingId, out var current)
                    && ReferenceEquals(current, session)
                    && _sessions.Remove(routingId)
                )
                    readerLiveness?.ConnectionsChanged(_sessions.Count);
            })
        );
    }

    private ZLinkStreamSessionRuntime[] StopCore()
    {
        _stopping = true;
        _dueLiveness.Clear();
        readerLiveness?.Stop();
        var sessions = _sessions.Values.Concat(_retiredSessions).ToArray();
        _sessions.Clear();
        _retiredSessions.Clear();
        _disconnected.Clear();
        _disconnectedOrder.Clear();
        return sessions;
    }

    private SessionCreationAdmission PrepareGetOrCreate(
        RoutingId routingId,
        CancellationToken cancellationToken,
        long? queuedPacketGeneration
    )
    {
        if (
            queuedPacketGeneration is { } generation
            && _queuedPackets.GetValueOrDefault(routingId)?.Generation != generation
        )
            return new(null, null, false, false, false, true, cancellationToken);
        if (
            _stopping
            || _rejectedCreations.ContainsKey(routingId)
            || _disconnected.ContainsKey(routingId)
        )
            return new(null, null, false, false, true, false, cancellationToken);

        if (_sessions.TryGetValue(routingId, out var existing))
            return new(existing, null, false, false, false, false, cancellationToken);
        var reject = _rejectionCancellationToken.HasValue || drainAdmission.IsSealedOrShuttingDown;
        if (reject)
            return new(
                null,
                null,
                true,
                false,
                false,
                false,
                _rejectionCancellationToken ?? cancellationToken
            );

        if (!_sessionCreations.TryGetValue(routingId, out var creation))
        {
            creation = new TaskCompletionSource<ZLinkStreamSessionRuntime?>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            _sessionCreations.Add(routingId, creation);
            return new(null, creation, false, true, false, false, cancellationToken);
        }

        return new(null, creation, false, false, false, false, cancellationToken);
    }

    private SessionCreationCompletion CompleteCreation(
        RoutingId routingId,
        TaskCompletionSource<ZLinkStreamSessionRuntime?> creation,
        ZLinkStreamSessionRuntime created,
        CancellationToken cancellationToken
    )
    {
        if (
            !_sessionCreations.TryGetValue(routingId, out var active)
            || !ReferenceEquals(active, creation)
        )
            return new(null, true, false, CancellationToken.None);
        _sessionCreations.Remove(routingId);
        if (_stopping)
            return new(null, true, false, CancellationToken.None);
        if (_disconnected.ContainsKey(routingId))
            return new(null, true, false, CancellationToken.None);
        if (_sessions.TryGetValue(routingId, out var existing))
            return new(existing, true, false, CancellationToken.None);
        if (_rejectionCancellationToken.HasValue || drainAdmission.IsSealedOrShuttingDown)
            return new(null, true, true, _rejectionCancellationToken ?? cancellationToken);

        _sessions.Add(routingId, created);
        readerLiveness?.ConnectionsChanged(_sessions.Count);
        return new(created, false, false, CancellationToken.None);
    }

    private bool OwnsCreation(
        RoutingId routingId,
        TaskCompletionSource<ZLinkStreamSessionRuntime?> creation
    ) =>
        _sessionCreations.TryGetValue(routingId, out var active)
        && ReferenceEquals(active, creation);

    private ValueTask<bool> OwnsCreationAsync(
        RoutingId routingId,
        TaskCompletionSource<ZLinkStreamSessionRuntime?> creation
    ) => _lane.RunAsync(() => OwnsCreation(routingId, creation));

    private void RememberDisconnected(RoutingId routingId)
    {
        if (_disconnected.ContainsKey(routingId))
            return;
        var node = _disconnectedOrder.AddLast(routingId);
        _disconnected.Add(routingId, node);
        if (_disconnected.Count <= DisconnectedRoutingIdLimit)
            return;
        var oldest = _disconnectedOrder.First!;
        _disconnectedOrder.RemoveFirst();
        _disconnected.Remove(oldest.Value);
    }

    private bool ClearDisconnected(RoutingId routingId)
    {
        if (!_disconnected.Remove(routingId, out var node))
            return false;
        _disconnectedOrder.Remove(node);
        return true;
    }

    private readonly record struct SessionCreationAdmission(
        ZLinkStreamSessionRuntime? Existing,
        TaskCompletionSource<ZLinkStreamSessionRuntime?>? Creation,
        bool Reject,
        bool Creator,
        bool Stopped,
        bool StalePacket,
        CancellationToken RejectionCancellationToken
    );

    private sealed class QueuedPacketState
    {
        internal int Count;
        internal long Generation;
    }

    private readonly record struct SessionCreationCompletion(
        ZLinkStreamSessionRuntime? Result,
        bool DisposeCreated,
        bool RejectCreated,
        CancellationToken RejectionCancellationToken
    );

    private ValueTask RejectNewSessionAsync(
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
        bool Accepted,
        long Generation = 0
    )
    {
        public static PacketAdmission Rejected => new(null, false);
    }
}
