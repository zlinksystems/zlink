using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkStreamSessionRuntime : IAsyncDisposable
{
    private readonly ZLinkSessionContext _context;
    internal string AdmissionSessionId { get; } = Guid.NewGuid().ToString("N");
    internal bool AdmissionWasEnqueued => _enqueuedForAdmission;
    internal CancellationToken AdmissionStopToken => _admissionClosed;
    private readonly ZLinkAdmissionQueueNode? _admissionQueue;
    private readonly string? _streamName;
    private bool _enqueuedForAdmission;
    private CancellationTokenSource? _admissionStop;
    private readonly CancellationToken _admissionClosed;
    private readonly ZLinkMessageFlowTracer _flow;
    private readonly ZLinkStreamSessionLiveness _liveness;
    private readonly Action<LivenessTimer>? _markLivenessDue;
    private LivenessTimer? _livenessTimer;
    private readonly ZLinkScopedHandlerInstanceOwner _handlerInstances;
    private IZLinkSession _handler = null!;
    private readonly Action<ZLinkStreamSessionRuntime> _removeSession;
    private readonly ZLinkFrameworkRuntime _runtime;
    private readonly AsyncServiceScope _scope;
    private readonly ZLinkSessionSerialExecutor _serial;
    private readonly IZLinkBackendStreamSocket _socket;
    private readonly string _transport;
    private readonly TimeProvider _timeProvider;
    private readonly ZLinkStateLane _lane = new();
    private readonly HashSet<ActorBindingReplacementIdentity> _receivedBindingReplacements = [];
    private readonly bool _requireConnectionReady;
    private readonly TaskCompletionSource<(
        string LocalAddr,
        string RemoteAddr,
        long ConnectedAt
    )> _connectionReady = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _connected;
    private readonly TaskCompletionSource<bool> _completion = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private readonly TaskCompletionSource<bool> _transportClosed = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private readonly CancellationTokenSource _terminalCallbackStop = new();
    private Task _terminalCallbackCancellation = Task.CompletedTask;
    private bool _terminalCallbackStopDisposed;
    private bool _terminalCallbackStopFinalizing;
    private TerminalClose? _terminalClose;
    private Task? _transportCloseTask;
    private Task? _disposeTask;
    private int _streamMetricActive;
    private int _terminalSucceeded = 1;
    private Exception? _terminalFailure;
    private int _suppressTerminalCallbacks;
    private int _serverDrainClosingSent;
    private int _applicationDispatchClosed;
    private int _actorBindingReplacementClosing;

    public static async ValueTask<ZLinkStreamSessionRuntime> CreateAsync(
        IServiceProvider services,
        IZLinkBackendStreamSocket socket,
        RoutingId routingId,
        Type? headerSessionType,
        Action<ZLinkStreamSessionRuntime> removeSession,
        string transport,
        TimeProvider timeProvider,
        bool actorDispatchEnabled = true,
        bool requireConnectionReady = false,
        ZLinkStreamNodeRegistration? livenessOptions = null,
        ZLinkStreamSessionLiveness.Reader? readerLiveness = null,
        Action<LivenessTimer>? markLivenessDue = null,
        ZLinkAdmissionQueueNode? admissionQueue = null,
        ZLinkConnectTokenVerificationRuntime? connectTokenVerification = null
    )
    {
        AsyncServiceScope scope = default;
        var scopeCreated = false;
        ZLinkStreamSessionRuntime? session = null;
        try
        {
            scope = services.CreateAsyncScope();
            scopeCreated = true;
            session = new ZLinkStreamSessionRuntime(
                scope,
                socket,
                routingId,
                removeSession,
                transport,
                timeProvider,
                actorDispatchEnabled,
                requireConnectionReady,
                livenessOptions,
                readerLiveness,
                markLivenessDue,
                admissionQueue,
                connectTokenVerification
            );
            session.Initialize(headerSessionType);
            return session;
        }
        catch (Exception initializationFailure)
        {
            var failures = new ZLinkFailureCollector(initializationFailure);
            if (session is not null)
                await failures
                    .CaptureAsync(session.DisposeInitializationAsync)
                    .ConfigureAwait(false);
            else if (scopeCreated)
                await failures.CaptureAsync(scope.DisposeAsync).ConfigureAwait(false);
            failures.ThrowIfAny();
            throw new InvalidOperationException(
                "Unreachable after session initialization cleanup."
            );
        }
    }

    private ZLinkStreamSessionRuntime(
        AsyncServiceScope scope,
        IZLinkBackendStreamSocket socket,
        RoutingId routingId,
        Action<ZLinkStreamSessionRuntime> removeSession,
        string transport,
        TimeProvider timeProvider,
        bool actorDispatchEnabled,
        bool requireConnectionReady,
        ZLinkStreamNodeRegistration? livenessOptions,
        ZLinkStreamSessionLiveness.Reader? readerLiveness,
        Action<LivenessTimer>? markLivenessDue,
        ZLinkAdmissionQueueNode? admissionQueue,
        ZLinkConnectTokenVerificationRuntime? connectTokenVerification
    )
    {
        _scope = scope;
        _admissionQueue = admissionQueue;
        _admissionStop = admissionQueue is null ? null : new CancellationTokenSource();
        _admissionClosed = _admissionStop?.Token ?? default;
        _streamName = livenessOptions?.StreamNodeName;
        _socket = socket;
        _transport = transport;
        _timeProvider = timeProvider;
        _removeSession = removeSession;
        _runtime = scope.ServiceProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        _requireConnectionReady = requireConnectionReady;
        _markLivenessDue = markLivenessDue;
        _handlerInstances = new ZLinkScopedHandlerInstanceOwner(scope.ServiceProvider);
        Stream = new ZLinkManagedStream(socket, routingId, _runtime.Registration.Codecs);
        _flow = new ZLinkMessageFlowTracer(
            _runtime.Registration.DispatchOptions,
            ZLinkMessageFlowTracer.GetLogger(scope.ServiceProvider),
            _runtime
        );
        _liveness = new ZLinkStreamSessionLiveness(timeProvider, livenessOptions, readerLiveness);
        var handlers = new ZLinkSessionHandlerRegistry(_handlerInstances);
        _context = new ZLinkSessionContext(
            _runtime,
            Stream,
            handlers,
            CloseAsync,
            CloseByProxyAsync,
            actorDispatchEnabled,
            connectTokenVerification,
            _streamName
        );
        _context.SessionRuntime = this;
        Handlers = handlers;
        _serial = new ZLinkSessionSerialExecutor(_runtime.ExecutionOwner, _runtime.ErrorSink);
    }

    public ZLinkManagedStream Stream { get; }

    private ZLinkSessionHandlerRegistry Handlers { get; }

    internal void RequestStop()
    {
        StopAdmission();
        _serial.RequestStop();
    }

    private void StopAdmission()
    {
        using var stop = Interlocked.Exchange(ref _admissionStop, null);
        stop?.Cancel();
    }

    private void Initialize(Type? headerSessionType)
    {
        Handlers.BindContext(_context);
        _handler = (IZLinkSession)
            ActivatorUtilities.CreateInstance(_scope.ServiceProvider, headerSessionType!, _context);
        if (!ReferenceEquals(_handler.Context, _context))
            throw new InvalidOperationException(
                $"Session '{_handler.GetType().FullName}' must expose the context provided by the runtime."
            );
        Handlers.BindSession(_handler);
        Handlers.AddScannedHandlers(_runtime.Registration.ScannedHandlerCatalog.SessionHandlers);
        _handler.Configure();
        Handlers.Bind();
    }

    private async ValueTask DisposeInitializationAsync()
    {
        _context.TokenLifecycle.Close();
        var failures = new ZLinkFailureCollector();
        await failures.CaptureAsync(_serial.DisposeAsync).ConfigureAwait(false);
        await failures.CaptureAsync(DisposeTerminalCallbackStopAsync).ConfigureAwait(false);
        await failures.CaptureAsync(_handlerInstances.DisposeAsync).ConfigureAwait(false);
        await failures.CaptureAsync(_scope.DisposeAsync).ConfigureAwait(false);
        failures.ThrowIfAny();
    }

    internal async ValueTask DisposeUncommittedAsync()
    {
        _context.TokenLifecycle.Close();
        var failures = new ZLinkFailureCollector();
        await failures.CaptureAsync(_serial.DisposeAsync).ConfigureAwait(false);
        await failures.CaptureAsync(DisposeTerminalCallbackStopAsync).ConfigureAwait(false);
        await failures
            .CaptureAsync(() => _context.CleanupAsync(CancellationToken.None))
            .ConfigureAwait(false);
        await failures.CaptureAsync(_handlerInstances.DisposeAsync).ConfigureAwait(false);
        await failures.CaptureAsync(_scope.DisposeAsync).ConfigureAwait(false);
        failures.ThrowIfAny();
    }

    public ValueTask DisposeAsync()
    {
        return new ValueTask(
            AwaitStateLane(_lane.RunAsync(() => _disposeTask ??= StartDisposeCore()))
        );
    }

    private Task StartDisposeCore()
    {
        if (ExecutionContext.IsFlowSuppressed())
            return Task.Run(DisposeCoreAsync, CancellationToken.None);

        using (ExecutionContext.SuppressFlow())
            return Task.Run(DisposeCoreAsync, CancellationToken.None);
    }

    private async Task DisposeCoreAsync()
    {
        _context.TokenLifecycle.Close();
        var disposeOwnsDisconnect = ClaimCloseForDisposal();
        var cleanup = CleanupAfterTransportClosedAsync();
        var failures = new List<Exception>();
        await CaptureAsync(_serial.DisposeAsync).ConfigureAwait(false);
        if (disposeOwnsDisconnect)
        {
            if (await TryCloseTransportAsync().ConfigureAwait(false))
                RecordStreamClosedMetric(Volatile.Read(ref _terminalClose)!.Reason);
            else
                MarkTerminalFailed();
            if (Volatile.Read(ref _suppressTerminalCallbacks) == 0)
                await CaptureAsync(InvokeDisconnectedLifecycleAsync).ConfigureAwait(false);
        }
        await CaptureAsync(DisposeTerminalCallbackStopAsync).ConfigureAwait(false);
        await CaptureAsync(() => new ValueTask(cleanup)).ConfigureAwait(false);
        Capture(() => _removeSession(this));
        if (_enqueuedForAdmission)
            await CaptureAsync(() =>
                    _admissionQueue!.EndedAsync(
                        _streamName!,
                        Stream.RoutingId!.Value,
                        _admissionClosed,
                        AdmissionSessionId
                    )
                )
                .ConfigureAwait(false);
        await CaptureAsync(_handlerInstances.DisposeAsync).ConfigureAwait(false);
        await CaptureAsync(_scope.DisposeAsync).ConfigureAwait(false);
        if (failures.Count > 0)
            MarkTerminalFailed(failures[0]);
        _completion.TrySetResult(failures.Count == 0 && Volatile.Read(ref _terminalSucceeded) != 0);
        if (failures.Count == 1)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures.Count > 1)
            throw new AggregateException(failures);
        return;

        async Task CleanupAfterTransportClosedAsync()
        {
            await _transportClosed.Task.ConfigureAwait(false);
            await _context.CleanupAsync(CancellationToken.None).ConfigureAwait(false);
        }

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

        void Capture(Action cleanup)
        {
            try
            {
                cleanup();
            }
            catch (Exception exception)
            {
                failures.Add(exception);
            }
        }
    }

    public ZLinkSerialPostAdmission EnqueueConnected(
        string localAddr,
        string remoteAddr,
        long? connectedAt = null
    )
    {
        if (
            _connectionReady.TrySetResult(
                (localAddr, remoteAddr, connectedAt ?? _timeProvider.GetTimestamp())
            ) && _markLivenessDue is not null
        )
        {
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (IsClosing || _livenessTimer is not null)
                        return;
                    _livenessTimer = new LivenessTimer(this);
                    _livenessTimer.MarkDue();
                })
            );
        }
        return _serial.ExecuteControl(
            cancellationToken => MarkConnectedAsync(localAddr, remoteAddr, cancellationToken),
            transferred: false
        );
    }

    internal void RecordRejectedApplicationInbound()
    {
        _liveness.RecordInbound();
        _liveness.RecordApplicationInbound();
    }

    public void EnqueuePacket(
        Message header,
        Message payload,
        ZlinkStreamHeader decoded,
        ZLinkApplicationJobQueueLease? applicationJobAdmission = null,
        ZLinkAuthenticationAdmission.Lease? authentication = null,
        ZLinkStreamUnreliableMetadata? unreliable = null
    )
    {
        if (
            TryEnqueuePacket(
                header,
                payload,
                decoded,
                applicationJobAdmission,
                authentication: authentication,
                unreliable: unreliable
            ) == ZLinkSerialPostAdmission.Accepted
        )
            return;
        authentication?.Release();
        DisposeRejectedPacket(header, payload, applicationJobAdmission);
    }

    public ZLinkSerialPostAdmission TryEnqueuePacket(
        Message header,
        Message payload,
        ZlinkStreamHeader decoded,
        ZLinkApplicationJobQueueLease? applicationJobAdmission = null,
        IDisposable? payloadOwner = null,
        ZLinkAuthenticationAdmission.Lease? authentication = null,
        ZLinkStreamUnreliableMetadata? unreliable = null
    )
    {
        if (Volatile.Read(ref _applicationDispatchClosed) != 0)
            return ZLinkSerialPostAdmission.Closed;
        _liveness.RecordInbound();
        var admission = _serial.ExecuteApplication(
            async cancellationToken =>
            {
                using var payloadOwnerScope = payloadOwner;
                using var admissionScope = applicationJobAdmission is { } admission
                    ? ZLinkApplicationJobQueueInvocation.Enter(admission)
                    : null;
                await DispatchPacketAsync(
                        header,
                        payload,
                        decoded,
                        cancellationToken,
                        authentication,
                        unreliable
                    )
                    .ConfigureAwait(false);
            },
            applicationJobAdmission is not null,
            authentication
        );
        if (admission == ZLinkSerialPostAdmission.Accepted)
            _liveness.RecordApplicationInbound();
        return admission;
    }

    internal bool TryEnqueueActorBindingReplaced(
        string actorId,
        RoutingId sessionOwnerNodeRid,
        ulong sessionOwnerNodeGeneration,
        string sessionOwnerId,
        ulong sessionOwnerLeaseGeneration,
        RoutingId sessionRid,
        ulong retiredBindingGeneration,
        ZLinkSessionPushIdentity? pending = null
    )
    {
        var identity = new ActorBindingReplacementIdentity(
            actorId,
            new(
                sessionOwnerNodeRid,
                sessionOwnerNodeGeneration,
                sessionOwnerId,
                sessionOwnerLeaseGeneration,
                sessionRid,
                retiredBindingGeneration
            )
        );
        if (
            !AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (!_receivedBindingReplacements.Add(identity))
                        return false;
                    _serial.CloseApplicationAdmission();
                    Interlocked.Exchange(ref _applicationDispatchClosed, 1);
                    Interlocked.Exchange(ref _actorBindingReplacementClosing, 1);
                    return true;
                })
            )
        )
            return true;

        identity = identity with { Pending = pending };
        if (_serial.ExecuteInfrastructure(() => InvokeActorBindingReplacedAsync(identity)))
            return true;

        ScheduleRetiredSessionClose(identity, force: true);
        return false;
    }

    public async ValueTask<bool> DispatchControlPacketAsync(
        ZlinkStreamHeader decoded,
        ReadOnlyMemory<byte> payload
    )
    {
        try
        {
            return await _lane
                .RunAsync(() =>
                {
                    _liveness.RecordInbound();
                    ZLinkStreamControlFrames.Dispatch(Stream, decoded, payload, _flow);
                    return true;
                })
                .ConfigureAwait(false);
        }
        catch (Exception protocolError)
        {
            await CloseForProtocolErrorAsync(protocolError).ConfigureAwait(false);
            return false;
        }
    }

    internal async ValueTask AdvanceLivenessAsync(
        long timestamp,
        bool confirmExpiry,
        LivenessTimer? dueTimer = null
    )
    {
        var decision = await _lane
            .RunAsync(() =>
            {
                if (
                    IsClosing
                    || !_connectionReady.Task.IsCompletedSuccessfully
                    || _connectionReady.Task.Result.ConnectedAt > timestamp
                    || (dueTimer is not null && !ReferenceEquals(dueTimer, _livenessTimer))
                )
                    return ZLinkStreamLivenessDecision.None;

                var (next, delay) = _liveness.Evaluate(
                    _connectionReady.Task.Result.ConnectedAt,
                    timestamp,
                    confirmExpiry,
                    dueTimer
                );
                if (delay != Timeout.InfiniteTimeSpan)
                    dueTimer?.Arm(timestamp, delay);
                return next;
            })
            .ConfigureAwait(false);
        switch (decision)
        {
            case ZLinkStreamLivenessDecision.None:
                break;
            case ZLinkStreamLivenessDecision.SendHeartbeat:
                try
                {
                    ZLinkStreamControlFrames.SendHeartbeatPing(Stream);
                }
                catch (Exception error)
                {
                    TryScheduleTerminal(
                        ZlinkStreamCloseReason.TransportError,
                        () => CloseForTransportErrorAsync(error)
                    );
                }
                break;
            case ZLinkStreamLivenessDecision.IdleTimeout:
                TryScheduleTerminal(
                    ZlinkStreamCloseReason.IdleTimeout,
                    () =>
                        CloseForLivenessTimeoutAsync(
                            ZlinkStreamSessionClosingCodec.EncodeIdleTimeout()
                        )
                );
                break;
            case ZLinkStreamLivenessDecision.HeartbeatTimeout:
                TryScheduleTerminal(
                    ZlinkStreamCloseReason.HeartbeatTimeout,
                    () =>
                        CloseForLivenessTimeoutAsync(
                            ZlinkStreamSessionClosingCodec.EncodeHeartbeatTimeout()
                        )
                );
                break;
            default:
                throw new InvalidOperationException("Unknown STREAM liveness decision.");
        }
    }

    internal sealed class LivenessTimer : IDisposable
    {
        private readonly ITimer _timer;

        internal LivenessTimer(ZLinkStreamSessionRuntime session)
        {
            Session = session;
            if (ExecutionContext.IsFlowSuppressed())
                _timer = CreateTimer();
            else
            {
                using (ExecutionContext.SuppressFlow())
                    _timer = CreateTimer();
            }

            ITimer CreateTimer() =>
                session._timeProvider.CreateTimer(
                    static state => ((LivenessTimer)state!).MarkDue(),
                    this,
                    Timeout.InfiniteTimeSpan,
                    Timeout.InfiniteTimeSpan
                );
        }

        internal ZLinkStreamSessionRuntime Session { get; }

        internal void MarkDue() => Session._markLivenessDue!(this);

        internal LinkedListNode<LivenessTimer>? DeferredNode { get; set; }
        internal (long Deadline, long Id) ScheduleKey { get; set; }
        internal (long Deadline, long Target)? ObservedExpiry { get; set; }
        internal long? PendingDeadline { get; set; }
        internal (long Target, long Id) Target { get; set; }

        internal void Arm(long timestamp, TimeSpan delay)
        {
            // System.Threading.Timer accepts millisecond deadlines up to uint.MaxValue - 1.
            var remaining = delay - Session._timeProvider.GetElapsedTime(timestamp);
            var due = Math.Clamp(Math.Ceiling(remaining.TotalMilliseconds), 0, uint.MaxValue - 1);
            _timer.Change(TimeSpan.FromMilliseconds(due), Timeout.InfiniteTimeSpan);
        }

        public void Dispose()
        {
            Session._liveness.Cancel(this);
            _timer.Dispose();
        }
    }

    public void EnqueueDisconnected(ZLinkStreamError error)
    {
        _transportClosed.TrySetResult(true);
        TryScheduleTerminal(
            ZlinkStreamCloseReason.TransportError,
            () => CompleteSessionAsync(error, notifyDisconnected: true)
        );
        ZLinkUnawaitedSubmit.Observe(
            DisposeAsync(),
            $"stream-session-disconnected-dispose:{Stream.SessionId}",
            _runtime.ErrorSink
        );
    }

    public async ValueTask CloseAsync()
    {
        TryScheduleTerminal(
            ZlinkStreamCloseReason.ClientClose,
            () => CompleteAfterTransportClosedAsync(notifyDisconnected: true),
            socketClose: true
        );
        await CloseTransportAsync().ConfigureAwait(false);
    }

    public async ValueTask CloseByProxyAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        TryScheduleTerminal(
            ZlinkStreamCloseReason.ClientClose,
            () => CompleteAfterTransportClosedAsync(notifyDisconnected: false),
            socketClose: true
        );

        await CloseTransportAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal async ValueTask<bool> CloseForDrainAsync(CancellationToken cancellationToken)
    {
        var scheduled = TryScheduleTerminal(
            ZlinkStreamCloseReason.ServerDrain,
            () => CloseForDrainCoreAsync(cancellationToken)
        );
        if (!scheduled && !IsClosing)
            return false;
        try
        {
            return await _completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
        catch
        {
            return false;
        }
    }

    private async ValueTask CloseForDrainCoreAsync(CancellationToken cancellationToken)
    {
        var transportClosed = false;
        try
        {
            transportClosed = await SubmitServerDrainClosingAsync(cancellationToken)
                .ConfigureAwait(false);
            if (!transportClosed)
                transportClosed = await TryCloseTransportAsync().ConfigureAwait(false);
        }
        finally
        {
            _transportClosed.TrySetResult(transportClosed);
            await CompleteSessionAsync(null, true).ConfigureAwait(false);
        }
    }

    internal async ValueTask RequestForceStopForDrainAsync(CancellationToken cancellationToken)
    {
        await SubmitServerDrainClosingAsync(cancellationToken).ConfigureAwait(false);
        ClaimCloseForDisposal();
        Volatile.Write(ref _suppressTerminalCallbacks, 1);
        RequestTerminalCallbackStop();
        _serial.ForceStop();
        MarkTerminalFailed();
        _completion.TrySetResult(false);
    }

    private async ValueTask<bool> SubmitServerDrainClosingAsync(CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref _serverDrainClosingSent, 1) != 0)
            return false;
        try
        {
            var payload = ZlinkStreamSessionClosingCodec.EncodeServerDrain();
            await ZLinkStreamFrameWriter
                .WriteAsync(
                    Stream,
                    ZlinkStreamSessionClosingCodec.CreateHeader(),
                    payload.AsMemory(),
                    cancellationToken
                )
                .ConfigureAwait(false);
            return false;
        }
        catch (ZlinkSubmitException exception)
            when (exception.Result == ZlinkSubmitException.ErrorCode.NotConnected)
        {
            // The peer transport is already closed, so its teardown is complete.
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception exception)
        {
            MarkTerminalFailed(exception);
            return false;
        }
    }

    private async ValueTask MarkConnectedAsync(
        string localAddr,
        string remoteAddr,
        CancellationToken cancellationToken
    )
    {
        try
        {
            Stream.UpdateAddresses(localAddr, remoteAddr);
        }
        catch (InvalidOperationException unknownTransport)
        {
            // Core reported a connection whose transport sets no unreliable route: close it
            // rather than run it without one.
            TryScheduleTerminal(
                ZlinkStreamCloseReason.TransportError,
                () => CloseForTransportErrorAsync(unknownTransport)
            );
            throw;
        }
        if (Interlocked.Exchange(ref _connected, 1) != 0)
            return;

        RecordStreamOpenedMetric();
        await InvokeConnectedLifecycleAsync(cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask DispatchPacketAsync(
        Message header,
        Message payload,
        ZlinkStreamHeader decoded,
        CancellationToken cancellationToken,
        ZLinkAuthenticationAdmission.Lease? authentication,
        ZLinkStreamUnreliableMetadata? unreliable
    )
    {
        using (header)
        using (payload)
        {
            if (!await EnsureConnectedAsync(cancellationToken).ConfigureAwait(false))
                return;
            // Kind 6 without the UDP prefix is caught here, once the connection's route is known.
            if (
                unreliable is { FromUnreliableKind: true }
                && Stream.KnownRoute == ZLinkStreamRoute.Datagram
            )
            {
                await CloseForProtocolErrorAsync(ZlinkStreamHeaderCodec.UnreliableOnDatagramError())
                    .ConfigureAwait(false);
                return;
            }
            using var currentFlow = ZLinkFlowContext.Enter(
                decoded.FlowId,
                decoded.FlowOrigin is { } streamOrigin
                    ? ZLinkStreamHeaderCodec.ToFrameworkOrigin(streamOrigin)
                    : null,
                _flow.CaptureEnabled,
                ZLinkFlowOrigin.Inbound
            );

            if (_flow.Enabled(ZLinkMessageFlowOutcome.Received))
                _flow.Trace(
                    new ZLinkMessageFlowEvent(
                        ZLinkMessageFlowOutcome.Received,
                        ZLinkDispatchErrorSurface.StreamSession,
                        decoded.RequestSeq.HasValue
                            ? ZLinkDispatchMessageKind.Request
                            : ZLinkDispatchMessageKind.Send,
                        decoded.Name,
                        CorrelationId: decoded.CorrelationId
                    )
                    {
                        StreamSessionId = Stream.SessionId,
                    }
                );

            if (
                _admissionQueue is { } queue
                && decoded.Kind == ZlinkStreamMessageKind.Request
                && decoded.Name == ZLinkAdmissionQueueNode.EnqueueName
            )
            {
                await DispatchAdmissionEnqueueAsync(queue, decoded, payload, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            var dispatch = _context.EnterDispatch(decoded, authentication, unreliable);
            if (dispatch is null)
            {
                if (unreliable is not null)
                    ZLinkRuntimeMetrics.RecordUnreliableStreamDrop("stale_binding");
                if (decoded.RequestSeq.HasValue)
                {
                    var error = new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.InvalidOperation,
                        "STREAM packet Actor slot is not a current binding."
                    );
                    if (_flow.CaptureEnabled)
                        _flow.TraceDispatchError(
                            new ZLinkDispatchFailure(
                                ZLinkDispatchErrorSurface.StreamSession,
                                ZLinkDispatchMessageKind.Request,
                                ZLinkDispatchErrorReason.StaleTarget,
                                ZLinkDispatchErrorAction.ReplyError,
                                decoded.Name,
                                CorrelationId: decoded.CorrelationId,
                                Exception: error
                            )
                        );
                    try
                    {
                        await _context
                            .ReplyErrorAsync(decoded, error, cancellationToken)
                            .ConfigureAwait(false);
                    }
                    catch (Exception replyException) when (IsClosedReplyFailure(replyException)) { }
                }
                else if (_flow.Enabled(ZLinkMessageFlowOutcome.Dropped))
                    _flow.Trace(
                        new ZLinkMessageFlowEvent(
                            ZLinkMessageFlowOutcome.Dropped,
                            ZLinkDispatchErrorSurface.StreamSession,
                            ZLinkDispatchMessageKind.Send,
                            decoded.Name,
                            CorrelationId: decoded.CorrelationId,
                            Result: ZLinkMessageFlowResult.Dropped,
                            Reason: ZLinkMessageFlowReason.StaleTarget
                        )
                    );
                return;
            }
            ulong permit = 0;
            var handlerSucceeded = false;
            try
            {
                var decodedPayload = ZLinkStreamPacketPayloadCodec.DecodeMessage(
                    decoded,
                    payload,
                    _runtime.Registration.Codecs,
                    _runtime.Registration.StreamCompressionCodec
                );
                ZLinkApplicationJobQueueInvocation.EnsureQueuedPermit();
                ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
                if (
                    _admissionQueue is { } admissionQueue
                    && authentication is { QueueEpoch: > 0 } lease
                )
                {
                    var decision = await admissionQueue
                        .AdmitAsync(
                            _streamName!,
                            Stream.RoutingId!.Value,
                            lease.QueueEpoch,
                            cancellationToken,
                            AdmissionSessionId
                        )
                        .ConfigureAwait(false);
                    if (!decision.Granted)
                    {
                        await ReplyAdmissionErrorAsync(
                                decoded,
                                new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.Unavailable,
                                    "Authentication permit unavailable."
                                ),
                                decision.QueueRequired
                                    ? ZLinkAdmissionQueueNode.QueueRequired
                                    : ZlinkStreamMetadata.Empty,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                        return;
                    }
                    permit = decision.Id;
                    await admissionQueue
                        .UsedAsync(_streamName!, Stream.RoutingId!.Value, AdmissionSessionId)
                        .ConfigureAwait(false);
                }
                if (_flow.Enabled(ZLinkMessageFlowOutcome.Dispatched))
                    _flow.Trace(
                        new ZLinkMessageFlowEvent(
                            ZLinkMessageFlowOutcome.Dispatched,
                            ZLinkDispatchErrorSurface.StreamSession,
                            decoded.RequestSeq.HasValue
                                ? ZLinkDispatchMessageKind.Request
                                : ZLinkDispatchMessageKind.Send,
                            decoded.Name,
                            CorrelationId: decoded.CorrelationId
                        )
                        {
                            StreamSessionId = Stream.SessionId,
                        }
                    );
                await _handler.OnDispatchAsync(dispatch, decodedPayload, cancellationToken);
                handlerSucceeded = true;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
            catch (Exception ex)
            {
                if (decoded.RequestSeq.HasValue && dispatch.TryClaimReply())
                {
                    try
                    {
                        await _context
                            .ReplyErrorAsync(decoded, ex, cancellationToken)
                            .ConfigureAwait(false);
                    }
                    catch (Exception replyException) when (IsClosedReplyFailure(replyException)) { }
                }
            }
            finally
            {
                if (authentication is not null)
                    _context.TokenLifecycle.FinishAuthentication(handlerSucceeded);
                _context.ExitDispatch();
                if (_admissionQueue is { } admissionQueue)
                    await admissionQueue.ReleaseAsync(permit).ConfigureAwait(false);
            }
        }
    }

    private async ValueTask DispatchAdmissionEnqueueAsync(
        ZLinkAdmissionQueueNode queue,
        ZlinkStreamHeader header,
        Message payload,
        CancellationToken cancellationToken
    )
    {
        try
        {
            if (
                header.Codec != ZlinkStreamCodec.Json
                || ZLinkStreamPacketPayloadCodec.Decode(
                    header,
                    payload,
                    typeof(AdmissionEnqueuePayload),
                    _runtime.Registration.Codecs,
                    _runtime.Registration.StreamCompressionCodec
                )
                    is null
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Invalid admission enqueue payload."
                );

            ZLinkApplicationJobQueueInvocation.EnsureQueuedPermit();
            ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
            _enqueuedForAdmission = true;
            var delivery = await queue
                .EnqueueAsync(
                    _streamName!,
                    Stream.RoutingId!.Value,
                    cancellationToken,
                    _admissionClosed,
                    AdmissionSessionId
                )
                .ConfigureAwait(false);
            await ZLinkAdmissionStreamPackets
                .DeliverAsync(Stream, delivery, header, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_admissionClosed.IsCancellationRequested) { }
        catch (ZLinkStreamPayloadDecodeException error)
        {
            await ReplyAdmissionErrorAsync(
                    header,
                    error,
                    ZlinkStreamMetadata.Empty,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
            when (ZLinkAdmissionQueueNode.IsSpotRequestFailure(error, cancellationToken))
        {
            _runtime.ErrorSink.ReportRuntimeTaskException("admission-queue-enqueue", error);
            await ReplyAdmissionErrorAsync(
                    header,
                    error,
                    ZlinkStreamMetadata.Empty,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
    }

    private async ValueTask ReplyAdmissionErrorAsync(
        ZlinkStreamHeader header,
        Exception error,
        ZlinkStreamMetadata metadata,
        CancellationToken cancellationToken
    )
    {
        try
        {
            if (_flow.DispatchErrorsEnabled)
                _flow.TraceDispatchError(
                    new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.StreamSession,
                        ZLinkDispatchMessageKind.Request,
                        ZLinkDispatchErrorReason.Backpressure,
                        ZLinkDispatchErrorAction.ReplyError,
                        header.Name,
                        SourceRid: Stream.SessionId,
                        CorrelationId: header.CorrelationId,
                        Exception: error
                    )
                );
            var (_, frame) = ZLinkSessionStreamTransport.EncodeError(header, error, metadata);
            await ZLinkSessionStreamTransport
                .SubmitAsync(Stream, frame, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception failure) when (IsClosedReplyFailure(failure)) { }
    }

    private sealed record AdmissionEnqueuePayload;

    internal async ValueTask CloseForProtocolErrorAsync(Exception error)
    {
        TryScheduleTerminal(
            ZlinkStreamCloseReason.ProtocolError,
            () =>
                CompleteSessionAsync(
                    new ZLinkStreamError(ZLinkStreamSessionError.Internal, error.Message),
                    notifyDisconnected: true
                )
        );
        try
        {
            ZLinkStreamControlFrames.SendProtocolError(Stream);
        }
        catch (Exception failure)
        {
            _runtime.ErrorSink.ReportRuntimeTaskException(
                nameof(CloseForProtocolErrorAsync),
                failure
            );
        }
        _ = await TryCloseTransportAsync().ConfigureAwait(false);
    }

    private async ValueTask CloseForLivenessTimeoutAsync(byte[] payload)
    {
        try
        {
            ZLinkStreamFrameWriter.Write(
                Stream,
                ZlinkStreamSessionClosingCodec.CreateHeader(),
                payload.AsMemory(),
                "Could not submit the liveness session-closing control packet."
            );
        }
        catch (Exception failure)
        {
            _runtime.ErrorSink.ReportRuntimeTaskException(
                nameof(CloseForLivenessTimeoutAsync),
                failure
            );
        }
        _ = await TryCloseTransportAsync().ConfigureAwait(false);
        await CompleteSessionAsync(null, notifyDisconnected: true).ConfigureAwait(false);
    }

    private async ValueTask CloseForTransportErrorAsync(Exception error)
    {
        _ = await TryCloseTransportAsync().ConfigureAwait(false);

        await CompleteSessionAsync(
                new ZLinkStreamError(ZLinkStreamSessionError.TransportError, error.Message),
                notifyDisconnected: true
            )
            .ConfigureAwait(false);
    }

    private async ValueTask CompleteAfterTransportClosedAsync(bool notifyDisconnected)
    {
        _ = await _transportClosed.Task.ConfigureAwait(false);
        await CompleteSessionAsync(null, notifyDisconnected).ConfigureAwait(false);
    }

    internal async ValueTask ForceCloseForShutdownAsync()
    {
        ClaimCloseForDisposal();
        Volatile.Write(ref _suppressTerminalCallbacks, 1);
        RequestTerminalCallbackStop();
        _serial.ForceStop();
        MarkTerminalFailed();
        _completion.TrySetResult(false);
        if (await TryCloseTransportAsync().ConfigureAwait(false))
            RecordStreamClosedMetric(Volatile.Read(ref _terminalClose)!.Reason);
    }

    internal void ConfirmNodeTransportDisposed()
    {
        RecordStreamClosedMetric(
            Volatile.Read(ref _terminalClose)?.Reason ?? ZlinkStreamCloseReason.TransportError
        );
    }

    private async ValueTask CompleteSessionAsync(ZLinkStreamError? error, bool notifyDisconnected)
    {
        if (await _transportClosed.Task.ConfigureAwait(false))
            RecordStreamClosedMetric(Volatile.Read(ref _terminalClose)!.Reason);
        else
            MarkTerminalFailed();

        Exception? callbackFailure = null;
        if (Volatile.Read(ref _suppressTerminalCallbacks) == 0 && error is { } streamError)
            try
            {
                using var flow = ZLinkFlowContext.Enter(
                    null,
                    null,
                    _flow.CaptureEnabled,
                    ZLinkFlowOrigin.Lifecycle
                );
                await InvokeTerminalCallbackAsync(cancellationToken =>
                        _handler.OnErrorAsync(streamError, cancellationToken)
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                callbackFailure = exception;
            }

        if (notifyDisconnected && Volatile.Read(ref _suppressTerminalCallbacks) == 0)
            try
            {
                await InvokeDisconnectedLifecycleAsync().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                MarkTerminalFailed(exception);
                callbackFailure = callbackFailure is null
                    ? exception
                    : new AggregateException(callbackFailure, exception);
            }

        ZLinkUnawaitedSubmit.Observe(
            DisposeAsync(),
            $"stream-session-dispose:{Stream.SessionId}",
            _runtime.ErrorSink
        );

        if (callbackFailure is not null)
        {
            MarkTerminalFailed(callbackFailure);
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(callbackFailure).Throw();
        }
    }

    internal bool IsTransportTerminating => Volatile.Read(ref _terminalClose) is not null;

    internal ZLinkMessageFlowReason? EgressStopReason =>
        Volatile.Read(ref _terminalClose)?.EgressStopReason;

    private static ZLinkMessageFlowReason GetEgressStopReason(
        ZlinkStreamCloseReason reason,
        bool socketClose = false
    ) =>
        socketClose || reason == ZlinkStreamCloseReason.ServerDrain
            ? ZLinkMessageFlowReason.Shutdown
            : ZLinkMessageFlowReason.StaleTarget;

    private bool IsClosing =>
        IsTransportTerminating || Volatile.Read(ref _actorBindingReplacementClosing) != 0;

    private async ValueTask InvokeActorBindingReplacedAsync(
        ActorBindingReplacementIdentity identity
    )
    {
        var deadline = false;
        using var callbackDeadline = CancellationTokenSource.CreateLinkedTokenSource(
            _terminalCallbackStop.Token
        );
        callbackDeadline.CancelAfter(_runtime.Registration.SessionReplacementCallbackTimeout);
        try
        {
            ZLinkApplicationJobQueueInvocation.EnsureQueuedPermit();
            ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
            var operation = _handler.OnActorBindingReplacedAsync(
                identity.ActorId,
                callbackDeadline.Token
            );
            if (!operation.IsCompletedSuccessfully)
                await operation.AsTask().WaitAsync(callbackDeadline.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (callbackDeadline.IsCancellationRequested)
        {
            deadline = true;
        }
        catch (Exception failure)
        {
            _runtime.TryReportUnhandledCallbackException(failure);
        }

        // A callback failure still has a terminal callback boundary. A
        // callback deadline is a force-close boundary and does not extend the
        // fixed grace window.
        ScheduleRetiredSessionClose(identity, force: deadline);
    }

    private void ScheduleRetiredSessionClose(ActorBindingReplacementIdentity identity, bool force)
    {
        if (force)
        {
            _ = CloseRetiredSessionIfExactAsync(identity);
            return;
        }

        // The grace delay starts without the caller's ExecutionContext, so a
        // state-lane marker never reaches the delayed close. The pending delay
        // keeps itself alive until it fires; CloseRetiredSessionIfExactAsync is
        // the only close decision, including after this session is disposed.
        _ = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
            CloseRetiredSessionAfterGraceAsync(identity)
        );
    }

    private async Task CloseRetiredSessionAfterGraceAsync(ActorBindingReplacementIdentity identity)
    {
        await Task.Delay(ZLinkServiceRuntimeRules.ActorBindingReplacementCloseDelay, _timeProvider)
            .ConfigureAwait(false);
        await CloseRetiredSessionIfExactAsync(identity).ConfigureAwait(false);
    }

    private ValueTask CloseRetiredSessionIfExactAsync(ActorBindingReplacementIdentity identity)
    {
        var table = _context.Runtime._actorBoundSessionCoordinator._sessionBindings;
        if (
            !AwaitStateLane(
                table.IsRetiredSessionAsync(
                    ZLinkActorId.FromBoundary(identity.ActorId, nameof(identity.ActorId)),
                    identity.Session,
                    _context,
                    identity.Pending
                )
            )
        )
            return ValueTask.CompletedTask;

        if (
            !TryScheduleTerminal(
                ZlinkStreamCloseReason.TransportError,
                () => CompleteAfterTransportClosedAsync(notifyDisconnected: true)
            )
        )
            return ValueTask.CompletedTask;

        // The close starts outside the serial executor. The fixed timer above
        // is therefore independent of queued application work and never
        // occupies a serial turn while waiting.
        _ = CloseTransportAsync();
        return ValueTask.CompletedTask;
    }

    private bool TryScheduleTerminal(
        ZlinkStreamCloseReason reason,
        Func<ValueTask> finalWork,
        bool socketClose = false
    )
    {
        var (scheduled, rejected) = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_terminalClose is not null)
                    return (Scheduled: false, Rejected: false);

                var terminal = new TerminalClose(
                    reason,
                    GetEgressStopReason(reason, socketClose),
                    DisposeOwnsClose: false
                );
                SetTerminalClose(terminal);
                if (EnqueueTerminalOutsideStateLane(finalWork))
                    return (Scheduled: true, Rejected: false);

                Volatile.Write(ref _terminalClose, terminal with { DisposeOwnsClose = true });
                return (Scheduled: false, Rejected: true);
            })
        );

        if (rejected)
        {
            MarkTerminalFailed();
            ZLinkUnawaitedSubmit.Observe(
                DisposeAsync(),
                $"stream-session-rejected-terminal-dispose:{Stream.SessionId}",
                _runtime.ErrorSink
            );
        }
        return scheduled;
    }

    private void SetTerminalClose(TerminalClose terminal)
    {
        Volatile.Write(ref _terminalClose, terminal);
        StopAdmission();
        _runtime.StopSessionEgress(_context);
        _livenessTimer?.Dispose();
        _livenessTimer = null;
    }

    private bool EnqueueTerminalOutsideStateLane(Func<ValueTask> finalWork)
    {
        // The serial runner creates its task while this state-lane turn owns
        // terminal state. Do not let that task inherit the lane's AsyncLocal:
        // terminal completion re-enters this runtime to start finalization.
        if (ExecutionContext.IsFlowSuppressed())
            return _serial.ExecuteFinal(finalWork);

        using (ExecutionContext.SuppressFlow())
            return _serial.ExecuteFinal(finalWork);
    }

    private bool ClaimCloseForDisposal()
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_terminalClose is { } terminalClose)
                    return terminalClose.DisposeOwnsClose;
                const ZlinkStreamCloseReason reason = ZlinkStreamCloseReason.TransportError;
                SetTerminalClose(
                    new TerminalClose(reason, GetEgressStopReason(reason, socketClose: true), true)
                );
                return true;
            })
        );
    }

    private static void DisposeRejectedPacket(
        Message header,
        Message payload,
        ZLinkApplicationJobQueueLease? applicationJobAdmission
    )
    {
        header.Dispose();
        payload.Dispose();
        applicationJobAdmission?.Dispose();
    }

    private async ValueTask<bool> EnsureConnectedAsync(CancellationToken cancellationToken)
    {
        if (
            _requireConnectionReady
            && (
                string.IsNullOrWhiteSpace(Stream.LocalAddr)
                || string.IsNullOrWhiteSpace(Stream.RemoteAddr)
            )
        )
        {
            try
            {
                var metadata = await _connectionReady
                    .Task.WaitAsync(_runtime.Registration.DefaultRequestTimeout, cancellationToken)
                    .ConfigureAwait(false);
                await MarkConnectedAsync(metadata.LocalAddr, metadata.RemoteAddr, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (TimeoutException timeout)
            {
                TryScheduleTerminal(
                    ZlinkStreamCloseReason.TransportError,
                    () => CloseForTransportErrorAsync(timeout)
                );
                return false;
            }
        }

        if (
            string.IsNullOrWhiteSpace(Stream.LocalAddr)
            || string.IsNullOrWhiteSpace(Stream.RemoteAddr)
        )
            return !_requireConnectionReady;

        if (Interlocked.CompareExchange(ref _connected, 1, 0) != 0)
            return true;

        RecordStreamOpenedMetric();
        await InvokeConnectedLifecycleAsync(cancellationToken).ConfigureAwait(false);
        return true;
    }

    private async ValueTask InvokeConnectedLifecycleAsync(CancellationToken cancellationToken)
    {
        using var flow = ZLinkFlowContext.Enter(
            null,
            null,
            _flow.CaptureEnabled,
            ZLinkFlowOrigin.Lifecycle
        );
        await _handler.OnConnectedAsync(cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask InvokeDisconnectedLifecycleAsync()
    {
        using var flow = ZLinkFlowContext.Enter(
            null,
            null,
            _flow.CaptureEnabled,
            ZLinkFlowOrigin.Lifecycle
        );
        await InvokeTerminalCallbackAsync(_handler.OnDisconnectedAsync).ConfigureAwait(false);
    }

    private async ValueTask<bool> TryCloseTransportAsync()
    {
        try
        {
            await CloseTransportAsync().ConfigureAwait(false);
            return true;
        }
        catch (Exception exception)
        {
            MarkTerminalFailed(exception);
            return false;
        }
    }

    private Task CloseTransportAsync()
    {
        var (closeTask, owner) = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_transportCloseTask is not null)
                    return (_transportCloseTask, (TaskCompletionSource?)null);
                if (_transportClosed.Task.IsCompletedSuccessfully && _transportClosed.Task.Result)
                    return (Task.CompletedTask, (TaskCompletionSource?)null);
                var owner = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _transportCloseTask = owner.Task;
                return (_transportCloseTask, owner);
            })
        );

        if (owner is not null)
            StartCloseTransportCore(owner);
        return closeTask;
    }

    private void StartCloseTransportCore(TaskCompletionSource completion)
    {
        if (ExecutionContext.IsFlowSuppressed())
        {
            _ = CloseTransportCoreAsync(completion);
            return;
        }

        using (ExecutionContext.SuppressFlow())
            _ = CloseTransportCoreAsync(completion);
    }

    private async Task CloseTransportCoreAsync(TaskCompletionSource completion)
    {
        try
        {
            await Stream.CloseAsync().ConfigureAwait(false);
            _transportClosed.TrySetResult(true);
            completion.TrySetResult();
        }
        catch (Exception exception)
        {
            _transportClosed.TrySetResult(false);
            completion.TrySetException(exception);
        }
    }

    private async ValueTask InvokeTerminalCallbackAsync(Func<CancellationToken, ValueTask> callback)
    {
        _terminalCallbackStop.Token.ThrowIfCancellationRequested();
        ZLinkApplicationJobQueueInvocation.EnsureQueuedPermit();
        ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
        var operation = callback(_terminalCallbackStop.Token);
        if (operation.IsCompletedSuccessfully)
            return;

        var task = operation.AsTask();
        try
        {
            await task.WaitAsync(_terminalCallbackStop.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_terminalCallbackStop.IsCancellationRequested)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (_terminalCallbackStop.IsCancellationRequested)
            { }
        }
    }

    private void RequestTerminalCallbackStop()
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _terminalCallbackStopDisposed
                    || _terminalCallbackStopFinalizing
                    || _terminalCallbackStop.IsCancellationRequested
                )
                    return;
                _terminalCallbackCancellation = _terminalCallbackStop.CancelAsync();
            })
        );
    }

    private async ValueTask DisposeTerminalCallbackStopAsync()
    {
        var cancellation = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                _terminalCallbackStopFinalizing = true;
                return _terminalCallbackCancellation;
            })
        );
        try
        {
            await cancellation.ConfigureAwait(false);
        }
        finally
        {
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (!_terminalCallbackStopDisposed)
                    {
                        _terminalCallbackStop.Dispose();
                        _terminalCallbackStopDisposed = true;
                    }
                })
            );
        }
    }

    internal Exception? TerminalFailure => Volatile.Read(ref _terminalFailure);

    private void MarkTerminalFailed(Exception? failure = null)
    {
        if (failure is not null)
            Interlocked.CompareExchange(ref _terminalFailure, failure, null);
        Volatile.Write(ref _terminalSucceeded, 0);
    }

    private void RecordStreamOpenedMetric()
    {
        if (Interlocked.Exchange(ref _streamMetricActive, 1) == 0)
            ZLinkRuntimeMetrics.RecordStreamOpened(_transport);
    }

    private void RecordStreamClosedMetric(ZlinkStreamCloseReason reason)
    {
        if (Interlocked.Exchange(ref _streamMetricActive, 0) != 0)
            ZLinkRuntimeMetrics.RecordStreamClosed(_transport, reason);
    }

    private static bool IsClosedReplyFailure(Exception exception)
    {
        return exception is ObjectDisposedException or ZlinkCloseException
            || exception
                is ZlinkSubmitException
                {
                    Result: ZlinkSubmitException.ErrorCode.NotConnected
                        or ZlinkSubmitException.ErrorCode.Terminated
                        or ZlinkSubmitException.ErrorCode.InvalidHandle
                };
    }

    private sealed record TerminalClose(
        ZlinkStreamCloseReason Reason,
        ZLinkMessageFlowReason EgressStopReason,
        bool DisposeOwnsClose
    );

    private readonly record struct ActorBindingReplacementIdentity(
        string ActorId,
        ZLinkServiceWireCodec.BoundSessionReplacedRetiredSession Session,
        ZLinkSessionPushIdentity? Pending = null
    );
}
