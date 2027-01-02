using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkStreamNodeRuntime : IAsyncDisposable
{
    private readonly ZLinkStreamSessionTable _sessions;
    private readonly ZLinkStreamSessionLiveness.Reader _readerLiveness;
    private readonly ZLinkSessionSerialExecutor _controlIngress;
    private readonly CancellationTokenSource _stopSource = new();
    private readonly ZLinkRuntimeTaskRunner _taskRunner;
    private readonly ZLinkFrameworkRuntime _runtime;
    private readonly TimeProvider _timeProvider;
    private readonly ZLinkStreamNodeRegistration _livenessOptions;
    private readonly ZLinkAuthenticationAdmission _authenticationAdmission;
    private readonly ZLinkAdmissionQueueNode? _admissionQueue;
    private readonly ZLinkConnectTokenVerificationRuntime? _connectTokenVerification;
    private readonly long _maxMessageSize;
    private readonly ZLinkApplicationJobQueue _applicationJobQueue;
    private readonly bool _ownsApplicationJobQueue;
    private readonly object _startLock = new();
    private bool _started;
    private bool _stopRequested;
    private Task? _disposeTask;
    private Task? _receiveLoop;

    internal Task ReceiveCompletion => _receiveLoop ?? Task.CompletedTask;

    // The monitor loop closes the monitor when it returns.
    private readonly ZLinkReceiveSocketOwner _monitorOwner;
    private IZLinkBackendSocketPoller? _receivePoller;

    public ZLinkStreamNodeRuntime(
        string nodeName,
        IServiceProvider services,
        IZLinkBackendStreamSocket socket,
        IZLinkBackendSocketMonitor? monitor,
        Type? headerSessionType,
        ZLinkRuntimeTaskRunner taskRunner,
        string transport,
        TimeProvider? timeProvider = null,
        bool actorDispatchEnabled = false,
        string? boundEndpoint = null,
        string? advertisedEndpoint = null,
        long maxMessageSize = ZLinkSocketConfig.DefaultStreamMaxMessageSize,
        ZLinkApplicationJobQueue? applicationJobQueue = null,
        ZLinkAuthenticationAdmission? authenticationAdmission = null,
        ZLinkAdmissionQueueNode? admissionQueue = null,
        ZLinkConnectTokenVerificationRuntime? connectTokenVerification = null
    )
    {
        NodeName = nodeName;
        Socket = socket;
        Monitor = monitor;
        _monitorOwner = new ZLinkReceiveSocketOwner(CloseMonitorAsync);
        BoundEndpoint = boundEndpoint;
        AdvertisedEndpoint = advertisedEndpoint;
        _taskRunner = taskRunner;
        _ownsApplicationJobQueue = applicationJobQueue is null;
        _applicationJobQueue =
            applicationJobQueue
            ?? new ZLinkApplicationJobQueue(
                ZLinkApplicationJobQueueCapacityResolver.Resolve(
                    ZLinkApplicationJobQueueProfile.Balanced,
                    int.MaxValue,
                    1
                )
            );
        _timeProvider = timeProvider ?? TimeProvider.System;
        _readerLiveness = new ZLinkStreamSessionLiveness.Reader(
            _timeProvider,
            () => _receivePoller!.Wake()
        );
        _maxMessageSize = maxMessageSize;
        var runtime = services.GetRequiredService<ZLinkFrameworkRuntime>();
        _runtime = runtime;
        runtime.Flow.PrepareDiagnostics();
        _livenessOptions =
            runtime.Registration.StreamNodes.GetValueOrDefault(nodeName)
            ?? new ZLinkStreamNodeRegistration { StreamNodeName = nodeName };
        _connectTokenVerification = connectTokenVerification;
        _authenticationAdmission =
            authenticationAdmission
            ?? new ZLinkAuthenticationAdmission(_livenessOptions.AuthenticationAdmission);
        _admissionQueue = admissionQueue;
        _controlIngress = new ZLinkSessionSerialExecutor(runtime.ExecutionOwner, runtime.ErrorSink);
        _sessions = new ZLinkStreamSessionTable(
            services,
            socket,
            headerSessionType,
            runtime.DrainAdmission,
            transport,
            _timeProvider,
            actorDispatchEnabled,
            _runtime.ErrorSink,
            _livenessOptions,
            _readerLiveness,
            admissionQueue,
            _connectTokenVerification
        );
    }

    public string NodeName { get; }

    public IZLinkBackendStreamSocket Socket { get; }

    public IZLinkBackendSocketMonitor? Monitor { get; private set; }

    internal string? BoundEndpoint { get; private set; }

    internal string? AdvertisedEndpoint { get; private set; }

    /// <summary>
    ///     Records the endpoint the node's socket bound. Startup creates the node as soon as
    ///     its socket exists, so the node owns the socket through every later step.
    /// </summary>
    internal void SetEndpoints(string boundEndpoint, string advertisedEndpoint)
    {
        BoundEndpoint = boundEndpoint;
        AdvertisedEndpoint = advertisedEndpoint;
    }

    /// <summary>Hands the socket monitor opened during startup to the node that owns it.</summary>
    internal void AttachMonitor(IZLinkBackendSocketMonitor monitor) => Monitor = monitor;

    internal void CollectRunning(List<string> items)
    {
        foreach (var session in AwaitStateLane(_sessions.SnapshotSessionsAsync()))
            session.CollectRunning(items);
    }

    internal int SessionCount => AwaitStateLane(_sessions.GetCountAsync());

    internal ValueTask<(int TotalCount, string[] SampleIds)> SnapshotPendingSessionsAsync(
        int maxSampleCount = 16
    ) => _sessions.SnapshotPendingSessionsAsync(maxSampleCount);

    internal async ValueTask RequestStopAsync()
    {
        lock (_startLock)
            _stopRequested = true;
        _stopSource.Cancel();
        _controlIngress.RequestStop();
        await _sessions.RequestStopAsync().ConfigureAwait(false);
    }

    internal ValueTask<bool> DrainSessionsAsync(
        CancellationToken cancellationToken,
        TimeSpan? closeDeadline = null
    )
    {
        if (closeDeadline is { } deadline)
            LimitLinger(deadline);
        return _sessions.DrainSessionsAsync(cancellationToken);
    }

    internal ValueTask SealSessionAdmissionAsync(CancellationToken cancellationToken) =>
        _sessions.SealAdmissionAsync(cancellationToken);

    internal ValueTask ForceStopSessionsAsync(CancellationToken cancellationToken) =>
        _sessions.ForceStopSessionsAsync(cancellationToken);

    public ValueTask DisposeAsync() => DisposeAsync(CancellationToken.None);

    internal void LimitLinger(TimeSpan closeDeadline) =>
        Socket.LimitLinger(
            closeDeadline - _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp())
        );

    internal ValueTask DisposeAsync(CancellationToken deadline, TimeSpan closeDeadline = default)
    {
        return new ValueTask(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () => DisposeCoreAsync(deadline, closeDeadline)
            )
        );
    }

    private async Task DisposeCoreAsync(CancellationToken deadline, TimeSpan closeDeadline)
    {
        var sessions = await _sessions.StopAsync().ConfigureAwait(false);
        var failures = new List<Exception>();
        await CaptureAsync(RequestStopAsync).ConfigureAwait(false);
        await CaptureAsync(() => DisposeSessionsAsync(sessions, deadline)).ConfigureAwait(false);
        await CaptureAsync(_controlIngress.DisposeAsync).ConfigureAwait(false);
        await CaptureAsync(_monitorOwner.CloseAsync).ConfigureAwait(false);

        if (_receiveLoop is not null)
            try
            {
                await _receiveLoop;
            }
            catch (OperationCanceledException) { }
            catch (ObjectDisposedException) { }
            catch (Exception exception)
            {
                failures.Add(exception);
            }

        await CaptureAsync(() => _receivePoller?.DisposeAsync() ?? ValueTask.CompletedTask)
            .ConfigureAwait(false);

        var socketDisposed = false;
        try
        {
            LimitLinger(closeDeadline);
        }
        catch (Exception exception)
        {
            failures.Add(exception);
        }
        try
        {
            await Socket.DisposeAsync().ConfigureAwait(false);
            socketDisposed = true;
        }
        catch (Exception exception)
        {
            failures.Add(exception);
        }
        if (socketDisposed)
            foreach (var session in sessions)
                session.ConfirmNodeTransportDisposed();
        if (failures.Count == 1)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures.Count > 1)
            throw new AggregateException(failures);
        _stopSource.Dispose();
        if (_ownsApplicationJobQueue)
            _applicationJobQueue.Dispose();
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
    }

    private async ValueTask DisposeSessionsAsync(
        IReadOnlyCollection<ZLinkStreamSessionRuntime> sessions,
        CancellationToken deadline
    )
    {
        if (sessions.Count == 0)
            return;

        var disposals = sessions
            .Select(static session => session.DisposeAsync().AsTask())
            .ToArray();
        try
        {
            await Task.WhenAll(disposals).WaitAsync(deadline).ConfigureAwait(false);
            return;
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested) { }

        var forcedCloses = sessions
            .Select(static session => session.ForceCloseForShutdownAsync().AsTask())
            .ToArray();
        for (var index = 0; index < disposals.Length; index++)
            ZLinkUnawaitedSubmit.Observe(
                new ValueTask(disposals[index]),
                $"stream-session-late-dispose:{index}",
                _runtime.ErrorSink
            );
        await Task.WhenAll(forcedCloses).ConfigureAwait(false);
    }

    /// <summary>
    ///     Creates the socket receive poller before loops start so startup fails fast if the
    ///     backend cannot allocate it.
    /// </summary>
    internal void PrepareReceivePoller()
    {
        lock (_startLock)
        {
            if (_stopRequested)
                return;
            _receivePoller ??= Socket.CreateReceivePoller();
        }
    }

    public void Start()
    {
        lock (_startLock)
        {
            if (_started || _stopRequested)
                return;
            _receivePoller ??= Socket.CreateReceivePoller();
            _receiveLoop ??= _taskRunner.Run($"stream-recv:{NodeName}", RunReceiveLoopUntilStopped);
            _monitorOwner.Start(
                _taskRunner,
                $"stream-monitor:{NodeName}",
                RunMonitorLoopUntilStopped
            );
            _started = true;
        }
    }

    private async ValueTask RunMonitorLoopUntilStopped(CancellationToken runtimeToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(
            _stopSource.Token,
            runtimeToken
        );
        await RunMonitorLoop(stop.Token).ConfigureAwait(false);
    }

    private ValueTask CloseMonitorAsync() =>
        Monitor is { } monitor ? monitor.DisposeAsync() : ValueTask.CompletedTask;

    private async ValueTask RunReceiveLoopUntilStopped(CancellationToken runtimeToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(
            _stopSource.Token,
            runtimeToken
        );
        var poller = _receivePoller!;
        var failureBackoff = new ZLinkPollingBackoff();
        try
        {
            while (!stop.IsCancellationRequested)
            {
                // A failed wait or resume ends this logical source.
                var readiness = await poller
                    .WaitAsync(
                        _readerLiveness.WakeRequested ? TimeSpan.Zero : Timeout.InfiniteTimeSpan,
                        stop.Token
                    )
                    .ConfigureAwait(false);
                if (!CanReceive(readiness))
                {
                    if (!_readerLiveness.WakeRequested)
                        continue;

                    // A wake can follow the native poll snapshot. Take a fresh snapshot before
                    // treating a wake without readiness as an empty receive round.
                    readiness = await poller
                        .WaitAsync(TimeSpan.Zero, stop.Token)
                        .ConfigureAwait(false);
                }
                var permitResumedAt = _readerLiveness.PermitResumedAt;
                if (
                    (CanReceive(readiness) || _readerLiveness.WakeRequested)
                    && !await ReceivePacketsAsync(stop.Token, failureBackoff).ConfigureAwait(false)
                )
                    return;
                if (stop.IsCancellationRequested)
                    return;
                var resumed = permitResumedAt != _readerLiveness.PermitResumedAt;
                if (resumed || _readerLiveness.WakeRequested)
                    await AdvanceDueLivenessAsync(resumed).ConfigureAwait(false);
            }
        }
        catch (Exception) when (stop.IsCancellationRequested) { }
        finally
        {
            await stop.CancelAsync().ConfigureAwait(false);
        }
    }

    private static bool CanReceive(ZLinkBackendSocketReadiness readiness) =>
        (
            readiness
            & (
                ZLinkBackendSocketReadiness.Readable
                | ZLinkBackendSocketReadiness.Error
                | ZLinkBackendSocketReadiness.Priority
            )
        ) != 0;

    private async ValueTask AdvanceDueLivenessAsync(bool resumed = false)
    {
        var timers = await _sessions.TakeDueLivenessAsync(resumed).ConfigureAwait(false);
        foreach (var timer in timers)
            await AdvanceLivenessAsync(timer.Session, _timeProvider.GetTimestamp(), true, timer)
                .ConfigureAwait(false);
        if (_readerLiveness.HasPendingExpiry)
            _readerLiveness.Wake();
    }

    private async ValueTask AdvanceLivenessAsync(
        ZLinkStreamSessionRuntime session,
        long timestamp,
        bool confirmExpiry,
        ZLinkStreamSessionRuntime.LivenessTimer dueTimer
    )
    {
        try
        {
            await session
                .AdvanceLivenessAsync(timestamp, confirmExpiry, dueTimer)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            _runtime.ErrorSink.ReportRuntimeTaskException(
                $"stream-liveness:{session.Stream.SessionId}",
                exception
            );
        }
    }

    private async ValueTask<ZLinkApplicationJobQueueReservation> WaitForPermitAsync(
        ValueTask<ZLinkApplicationJobQueueReservation> permit,
        CancellationToken stopToken
    )
    {
        var pending = _readerLiveness.WaitForPermitAsync(permit).AsTask();
        var poller = _receivePoller!;
        try
        {
            if (!pending.IsCompleted)
                pending.ConfigureAwait(false).GetAwaiter().UnsafeOnCompleted(poller.Wake);

            while (!pending.IsCompleted && !stopToken.IsCancellationRequested)
            {
                if (_readerLiveness.WakeRequested)
                    await AdvanceDueLivenessAsync().ConfigureAwait(false);
                if (!pending.IsCompleted)
                    await poller.WaitForWakeAsync(stopToken).ConfigureAwait(false);
            }
        }
        catch
        {
            ZLinkUnawaitedSubmit.Observe(
                ReleasePendingPermitAsync(),
                $"stream-permit:{NodeName}",
                _runtime.ErrorSink
            );
            throw;
        }

        return await pending.ConfigureAwait(false);

        async ValueTask ReleasePendingPermitAsync()
        {
            try
            {
                (await pending.ConfigureAwait(false)).Dispose();
            }
            catch (OperationCanceledException) when (stopToken.IsCancellationRequested) { }
        }
    }

    private async ValueTask<bool> ReceivePacketsAsync(
        CancellationToken stopToken,
        ZLinkPollingBackoff failureBackoff
    )
    {
        var batchStartedAt = Stopwatch.GetTimestamp();
        long batchBytes = 0;
        for (
            var receivedCount = 0;
            receivedCount < ZLinkReceiveBatchBudget.MaximumRecords
                && !stopToken.IsCancellationRequested;
            receivedCount++
        )
        {
            if (ZLinkReceiveBatchBudget.IsExhausted(receivedCount, batchBytes, batchStartedAt))
                break;
            RoutingId? routingId = null;
            ZLinkBackendStreamReceive? received = null;
            var permit = _applicationJobQueue.AcquireBatchAsync(
                1,
                stopToken,
                ZLinkApplicationJobOrigin.RemoteWithoutPause
            );
            if (!permit.IsCompleted)
                permit = WaitForPermitAsync(permit, stopToken);
            var reservation = await permit.ConfigureAwait(false);
            ZLinkApplicationJobQueueLease? admission = null;
            var expiryConfirmed = false;
            try
            {
                await _receivePoller!.ResumeAsync().ConfigureAwait(false);
                try
                {
                    try
                    {
                        var receiveStartedAt = _timeProvider.GetTimestamp();
                        if (!Socket.RecvPacket(out received, RecvFlags.DontWait))
                        {
                            _readerLiveness.RecordReceiveAttempt(
                                receiveStartedAt,
                                receivedFrame: false
                            );
                            break;
                        }
                        routingId = received?.SourceRoutingId;
                        if (
                            routingId is not { } sourceRoutingId
                            || received is null
                            || !received.HasPacket
                        )
                        {
                            received?.Dispose();
                            received = null;
                            reservation.Dispose();
                            _runtime.ErrorSink.ReportRuntimeTaskException(
                                $"stream-recv:{NodeName}",
                                new InvalidDataException(
                                    "STREAM packet did not provide a source routing id, header, and payload."
                                )
                            );
                            continue;
                        }
                        expiryConfirmed = _readerLiveness.RecordReceiveAttempt(
                            receiveStartedAt,
                            receivedFrame: true
                        );
                        var receivedBytes = received.ByteLength;
                        if (_maxMessageSize > 0 && receivedBytes > _maxMessageSize)
                            throw new InvalidDataException(
                                "EMSGSIZE: STREAM packet exceeds MaxMessageSize."
                            );
                        admission = reservation.Claim(receivedBytes)!;
                        var unreliable = received.Unreliable;
                        var packet = received.TakePacket();
                        received.Dispose();
                        received = null;
                        var frame = new ZLinkStreamInboundFrame(
                            packet.Header,
                            packet.Payload,
                            unreliable
                        )
                        {
                            ApplicationJobAdmission = admission,
                        };
                        admission = null;
                        await AdmitFrameAsync(sourceRoutingId, frame, receiveStartedAt)
                            .ConfigureAwait(false);
                        batchBytes = checked(batchBytes + receivedBytes);
                    }
                    catch (Exception exception)
                    {
                        received?.Dispose();
                        received = null;
                        admission?.Dispose();
                        admission = null;
                        reservation.Dispose();
                        if (routingId is { } sourceRoutingId)
                            HandlePeerReceiveFailure(sourceRoutingId, exception);
                        else
                            throw;
                    }
                }
                catch (Exception) when (stopToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (ObjectDisposedException)
                {
                    return false;
                }
                catch (ZlinkRecvException exception)
                    when (exception.Result
                            is ZlinkRecvException.ErrorCode.InternalError
                                or ZlinkRecvException.ErrorCode.InvalidHandle
                    )
                {
                    return false;
                }
                catch (Exception exception)
                {
                    _runtime.ErrorSink.ReportRuntimeTaskException(
                        $"stream-recv:{NodeName}",
                        exception
                    );
                    await failureBackoff.NoDataAsync(stopToken).ConfigureAwait(false);
                    return true;
                }
            }
            finally
            {
                received?.Dispose();
                admission?.Dispose();
                reservation.Dispose();
            }
            if (expiryConfirmed)
                break;
        }
        failureBackoff.Reset();
        return true;
    }

    private void HandlePeerReceiveFailure(RoutingId routingId, Exception exception)
    {
        try
        {
            Socket.DisconnectPeer(routingId);
        }
        catch (Exception disconnectFailure)
        {
            _runtime.ErrorSink.ReportRuntimeTaskException(
                $"stream-recv-disconnect:{NodeName}",
                disconnectFailure
            );
        }

        _runtime.ErrorSink.ReportRuntimeTaskException($"stream-recv-peer:{NodeName}", exception);
    }

    private async ValueTask AdmitFrameAsync(
        RoutingId routingId,
        ZLinkStreamInboundFrame frame,
        long receivedAt
    )
    {
        var queued = false;
        try
        {
            var header =
                frame.Header
                ?? throw new InvalidOperationException("STREAM frame header ownership was lost.");
            var payload =
                frame.Payload
                ?? throw new InvalidOperationException("STREAM frame payload ownership was lost.");

            if (
                _stopSource.IsCancellationRequested
                || await _sessions.IsStoppingAsync().ConfigureAwait(false)
            )
            {
                return;
            }

            ZlinkStreamHeader decoded;
            try
            {
                decoded = ZLinkStreamProtocolDefaults.DecodeHeader(
                    header.AsReadOnlyMemory(),
                    _runtime.Flow.CaptureEnabled
                );
                // A packet with the Core UDP prefix came over UDP, where kind 6 is a decode error.
                if (frame.Unreliable is not null)
                    ZlinkStreamHeaderCodec.RejectUnreliableOnDatagram(decoded.Kind);
            }
            catch (Exception protocolError)
            {
                if (await _sessions.TryGetAsync(routingId).ConfigureAwait(false) is not { } session)
                    throw;
                await session.CloseForProtocolErrorAsync(protocolError).ConfigureAwait(false);
                return;
            }

            var unreliable = frame.Unreliable;
            if (decoded.Kind == ZlinkStreamMessageKind.Unreliable)
            {
                // An Unreliable (kind 6) packet goes to the Send handlers with the same unreliable
                // metadata a UDP packet carries in its Core prefix, so the binding generation check
                // in the session dispatch applies to it (stream-connector spec §5.1, §5.6).
                unreliable = new ZLinkStreamUnreliableMetadata(
                    decoded.Channel,
                    decoded.BindingGeneration,
                    FromUnreliableKind: true
                );
                decoded = decoded with
                {
                    Kind = ZlinkStreamMessageKind.Send,
                    Channel = 0,
                    BindingGeneration = 0,
                };
            }
            else if (unreliable is not null && decoded.Kind != ZlinkStreamMessageKind.Send)
            {
                ZLinkRuntimeMetrics.RecordUnreliableStreamDrop("invalid_kind");
                return;
            }

            if ((decoded.Flags & ZlinkStreamHeaderFlags.PayloadCompressed) != 0)
                ZLinkStreamProtocolDefaults.EnsureDecompressedWithinLimit(
                    _runtime.Registration.StreamCompressionCodec,
                    payload.AsReadOnlyMemory(),
                    _maxMessageSize
                );

            if (decoded.Kind == ZlinkStreamMessageKind.Control)
            {
                // Control is transport infrastructure and does not create an application session.
                if (await _sessions.TryGetAsync(routingId).ConfigureAwait(false) is { } session)
                    await session
                        .DispatchControlPacketAsync(decoded, payload.AsReadOnlyMemory())
                        .ConfigureAwait(false);
                else
                {
                    var stream = new ZLinkManagedStream(
                        Socket,
                        routingId,
                        _runtime.Registration.Codecs,
                        _runtime.ErrorSink
                    );
                    try
                    {
                        ZLinkStreamControlFrames.Dispatch(
                            stream,
                            decoded,
                            payload.AsReadOnlyMemory(),
                            _runtime.Flow
                        );
                    }
                    catch (Exception protocolError)
                    {
                        _runtime.ErrorSink.ReportHandlerException(protocolError);
                        try
                        {
                            ZLinkStreamControlFrames.SendProtocolError(stream);
                        }
                        finally
                        {
                            await stream.CloseAsync().ConfigureAwait(false);
                        }
                    }
                }
                return;
            }

            frame.Decoded = decoded;
            frame.Unreliable = unreliable;
            var admission = await _sessions
                .AdmitAsync(routingId, frame, receivedAt)
                .ConfigureAwait(false);
            queued = admission.Queued;
            if (admission.Session is { } existing)
                await DeliverAsync(routingId, existing, frame).ConfigureAwait(false);
            else if (admission.Reject)
                await _sessions
                    .RejectNewSessionAsync(routingId, _stopSource.Token)
                    .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            _runtime.ErrorSink.ReportHandlerException(exception);
            throw;
        }
        finally
        {
            if (!queued)
                frame.Dispose();
        }
    }

    private async ValueTask DeliverAsync(
        RoutingId routingId,
        ZLinkStreamSessionRuntime session,
        ZLinkStreamInboundFrame frame
    )
    {
        var decoded = frame.Decoded;
        ZLinkAuthenticationAdmission.Lease? authentication = null;
        if (_authenticationAdmission.IsAuthentication(decoded))
        {
            var epoch = 0UL;
            if (_admissionQueue is { } queue)
            {
                epoch = queue.Verify(
                    decoded.Metadata.Get(ZLinkAdmissionQueueNode.TicketKey),
                    NodeName,
                    routingId
                );
                if (epoch == 0)
                {
                    frame.Dispose();
                    await RejectAuthenticationAsync(
                            routingId,
                            decoded,
                            ZLinkAdmissionQueueNode.QueueRequired,
                            "Authentication requires an admission ticket."
                        )
                        .ConfigureAwait(false);
                    return;
                }
            }

            authentication = _authenticationAdmission.TryAcquire(epoch);
            if (authentication is null)
            {
                frame.Dispose();
                await RejectAuthenticationAsync(
                        routingId,
                        decoded,
                        _authenticationAdmission.RetryMetadata,
                        "Authentication admission is full."
                    )
                    .ConfigureAwait(false);
                return;
            }
        }

        try
        {
            session.EnqueuePacket(
                frame.Header!,
                frame.Payload!,
                decoded,
                frame.ApplicationJobAdmission,
                authentication,
                frame.Unreliable
            );
            frame.Detach();
        }
        catch
        {
            authentication?.Release();
            throw;
        }
    }

    private async ValueTask RejectAuthenticationAsync(
        RoutingId routingId,
        ZlinkStreamHeader decoded,
        ZlinkStreamMetadata metadata,
        string message
    )
    {
        if (await _sessions.TryGetAsync(routingId).ConfigureAwait(false) is { } session)
            session.RecordRejectedApplicationInbound();

        var error = new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, message);
        using var flow = ZLinkFlowContext.Enter(
            decoded.FlowId,
            decoded.FlowOrigin is { } origin
                ? ZLinkStreamHeaderCodec.ToFrameworkOrigin(origin)
                : null,
            _runtime.Flow.CaptureEnabled,
            ZLinkFlowOrigin.Inbound
        );
        if (_runtime.Flow.DispatchErrorsEnabled)
            _runtime.Flow.TraceDispatchError(
                new ZLinkDispatchFailure(
                    ZLinkDispatchErrorSurface.StreamSession,
                    ZLinkDispatchMessageKind.Request,
                    ZLinkDispatchErrorReason.Backpressure,
                    ZLinkDispatchErrorAction.ReplyError,
                    decoded.Name,
                    SourceRid: routingId.ToString(),
                    CorrelationId: decoded.CorrelationId,
                    Exception: error
                )
            );
        var (_, reply) = ZLinkSessionStreamTransport.EncodeError(decoded, error, metadata);
        ZLinkUnawaitedSubmit.Observe(
            new ValueTask(Socket.SendAsync(routingId, reply, _stopSource.Token)),
            "stream-authentication-admission-rejection",
            _runtime.ErrorSink
        );
    }

    internal async ValueTask DeliverAdmissionAsync(
        AdmissionDelivery delivery,
        CancellationToken cancellationToken
    )
    {
        ZLinkAdmissionTicket.TryDecode(delivery.SessionRid, out var bytes);
        var session = await _sessions.TryGetAsync(RoutingId.From(bytes)).ConfigureAwait(false);
        if (session is null)
            return;
        ZLinkUnawaitedSubmit.Observe(
            ZLinkAdmissionStreamPackets.DeliverAsync(
                session.Stream,
                delivery,
                null,
                cancellationToken
            ),
            "admission-queue-delivery",
            _runtime.ErrorSink
        );
    }

    private async ValueTask DeliverPendingAsync(
        RoutingId id,
        ZLinkStreamSessionTable.Admission admission,
        ZLinkStreamSessionRuntime session
    )
    {
        while (await _sessions.TakeBatchAsync(id, admission).ConfigureAwait(false) is { } batch)
        {
            for (var frame = batch; frame is not null; frame = frame.Next)
            {
                using (frame)
                {
                    try
                    {
                        await DeliverAsync(id, session, frame).ConfigureAwait(false);
                    }
                    catch (Exception failure)
                    {
                        HandlePeerReceiveFailure(id, failure);
                    }
                }
            }
        }
    }

    private async Task OnMonitorEventAsync(ZLinkBackendSocketMonitorEvent monitorEvent)
    {
        if (await _sessions.IsStoppingAsync().ConfigureAwait(false))
            return;

        switch (monitorEvent.NativeEvent)
        {
            case ZLinkSocketNativeEventType.ConnectionReady:
                if ((monitorEvent.Flags & MonitorEventFlags.ConnectionReadyEdge) == 0)
                    break;
                if (monitorEvent.RoutingId is RoutingId readyRoutingId)
                {
                    var connectedAt = _timeProvider.GetTimestamp();
                    var admission = await _sessions
                        .ReadyAsync(readyRoutingId)
                        .ConfigureAwait(false);
                    if (admission is null)
                        break;
                    var connectedAdmission = _controlIngress.ExecuteControl(
                        async cancellationToken =>
                        {
                            var session = await _sessions
                                .CreateAsync(readyRoutingId, admission, cancellationToken)
                                .ConfigureAwait(false);
                            if (session is not null)
                            {
                                var sessionAdmission = session.EnqueueConnected(
                                    monitorEvent.LocalAddr,
                                    monitorEvent.RemoteAddr,
                                    connectedAt
                                );
                                await ReportControlAdmissionAsync(
                                        "stream-session-connected",
                                        sessionAdmission
                                    )
                                    .ConfigureAwait(false);
                                await DeliverPendingAsync(readyRoutingId, admission, session)
                                    .ConfigureAwait(false);
                            }
                        }
                    );
                    await ReportControlAdmissionAsync(
                            "stream-monitor-connected",
                            connectedAdmission
                        )
                        .ConfigureAwait(false);
                }
                break;
            case ZLinkSocketNativeEventType.Accepted:
                break;
            case ZLinkSocketNativeEventType.Disconnected:
                if (
                    await _sessions
                        .RecordDisconnectAsync(monitorEvent.RoutingId)
                        .ConfigureAwait(false) is
                    { } disconnectedSession
                )
                {
                    disconnectedSession.EnqueueDisconnected(
                        new ZLinkStreamError(
                            ZLinkStreamSessionError.TransportError,
                            monitorEvent.NativeEvent.ToString(),
                            NormalizeDisconnectReason(monitorEvent.Value)
                        )
                    );
                }
                break;
        }
    }

    internal static ZLinkDisconnectReason NormalizeDisconnectReason(ulong rawValue)
    {
        if (rawValue > int.MaxValue)
            return ZLinkDisconnectReason.Unknown;
        var candidate = (ZLinkDisconnectReason)(int)rawValue;
        return Enum.IsDefined(candidate) ? candidate : ZLinkDisconnectReason.Unknown;
    }

    private async Task ReportControlAdmissionAsync(
        string operation,
        ZLinkSerialPostAdmission admission
    )
    {
        if (admission == ZLinkSerialPostAdmission.Accepted)
            return;
        if (
            admission == ZLinkSerialPostAdmission.Closed
            && (
                _stopSource.IsCancellationRequested
                || await _sessions.IsStoppingAsync().ConfigureAwait(false)
            )
        )
            return;

        _runtime.ErrorSink.ReportRuntimeTaskException(
            operation,
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "The STREAM control queue closed before the monitor event was admitted."
            )
        );
    }

    private void ExpireConnection(RoutingId id)
    {
        Exception? failure = null;
        try
        {
            Socket.DisconnectPeer(id);
        }
        catch (Exception disconnectFailure)
        {
            failure = disconnectFailure;
        }
        _runtime.Flow.LogDiagnostic(
            LogLevel.Debug,
            failure,
            "STREAM handshake timed out for node {NodeName}, peer {PeerRoutingId}.",
            NodeName,
            id
        );
    }

    private async ValueTask RunMonitorLoop(CancellationToken cancellationToken)
    {
        var monitor = Monitor!;
        await using var poller = monitor.CreateReceivePoller();
        _sessions.AttachMonitor(poller);
        var readFailed = false;
        async ValueTask CheckAdmissions(bool empty)
        {
            if (await _sessions.ExpireAsync(empty).ConfigureAwait(false) is { } expired)
                foreach (var id in expired)
                    ExpireConnection(id);
        }

        async ValueTask WaitForRetry()
        {
            var start = _timeProvider.GetTimestamp();
            var interval = TimeSpan.FromMilliseconds(100);
            while (true)
            {
                var retry = interval - _timeProvider.GetElapsedTime(start);
                if (retry <= TimeSpan.Zero)
                    return;
                // A failed read cannot defer an earlier decision. Settle it
                // without touching the socket until the retry interval passes.
                var due = await _sessions.TimeUntilConfirmationAsync().ConfigureAwait(false);
                var delay = due < retry ? due : retry;
                if (delay > TimeSpan.Zero)
                    await Task.Delay(
                            TimeSpan.FromMilliseconds(Math.Ceiling(delay.TotalMilliseconds)),
                            _timeProvider,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                if (due >= retry)
                    return;
                await CheckAdmissions(empty: false).ConfigureAwait(false);
            }
        }

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                if (
                    !readFailed
                    && !_sessions.ExpiryDue
                    && await poller
                        .WaitAsync(Timeout.InfiniteTimeSpan, cancellationToken)
                        .ConfigureAwait(false) == ZLinkBackendSocketReadiness.None
                    && !_sessions.ExpiryDue
                )
                    continue;
                var startedAt = Stopwatch.GetTimestamp();
                var empty = false;
                for (
                    var count = 0;
                    !ZLinkReceiveBatchBudget.IsExhausted(count, 0, startedAt);
                    count++
                )
                {
                    var expiring = _sessions.ExpiryDue;
                    if (expiring)
                        await CheckAdmissions(empty: false).ConfigureAwait(false);
                    await poller.ResumeAsync().ConfigureAwait(false);
                    ZLinkBackendSocketMonitorEvent monitorEvent;
                    try
                    {
                        empty = !monitor.TryRecv(out monitorEvent);
                        readFailed = false;
                    }
                    catch (Exception ex)
                        when (!cancellationToken.IsCancellationRequested
                            && ex is not ObjectDisposedException
                            && ex
                                is not ZlinkRecvException
                                {
                                    Result: ZlinkRecvException.ErrorCode.InvalidHandle
                                }
                        )
                    {
                        if (!readFailed)
                            _runtime.Flow.LogDiagnostic(
                                LogLevel.Debug,
                                ex,
                                "STREAM monitor read failed for node {NodeName}.",
                                NodeName
                            );
                        readFailed = true;
                        await WaitForRetry().ConfigureAwait(false);
                        break;
                    }
                    if (empty)
                    {
                        if (expiring)
                            await CheckAdmissions(empty: true).ConfigureAwait(false);
                        break;
                    }
                    await OnMonitorEventAsync(monitorEvent).ConfigureAwait(false);
                }
                if (!empty)
                    await Task.Yield();
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (ObjectDisposedException)
            {
                return;
            }
            catch (ZlinkRecvException ex)
                when (ex.Result
                        is ZlinkRecvException.ErrorCode.InternalError
                            or ZlinkRecvException.ErrorCode.InvalidHandle
                )
            {
                return;
            }
        }
    }
}
