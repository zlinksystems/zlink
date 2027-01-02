using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkClientServerClientRuntime : IAsyncDisposable
{
    internal sealed class SubmissionCancellation : IDisposable
    {
        // 32 slots per core covers steady-state concurrent in-flight requests across
        // ThreadPool workers while bounding retained memory to at most 1024 entries
        // (~180 KB) and disposing excess entries when the pool is full.
        internal static readonly int MaxPooledSubmissions = Math.Clamp(
            Environment.ProcessorCount * 32,
            64,
            1024
        );

        [ThreadStatic]
        private static SubmissionCancellation? _threadLocalSpare;

        private static readonly object PoolGate = new();
        private static readonly SubmissionCancellation?[] Pool = new SubmissionCancellation?[
            MaxPooledSubmissions
        ];
        private static int _poolCount;

        private readonly CancellationTokenSource _source;
        private CancellationToken _callerCancellation;
        private CancellationTokenRegistration _callerRegistration;
        private TaskCompletionSource? _drainCancellation;
        private Task? _admitted;
        private int _drainCancellationStarted;
        private int _drainCancellationIssued;
        private int _backpressured;
        private int _disposed;

        internal SubmissionCancellation(CancellationToken callerCancellation)
            : this(new CancellationTokenSource()) => Initialize(callerCancellation);

        internal static SubmissionCancellation ForSubmission(CancellationToken callerCancellation)
        {
            var entry = _threadLocalSpare;
            if (entry is not null)
            {
                _threadLocalSpare = null;
            }
            else
            {
                lock (PoolGate)
                {
                    if (_poolCount > 0)
                    {
                        entry = Pool[--_poolCount];
                        Pool[_poolCount] = null;
                    }
                }
            }
            entry ??= new SubmissionCancellation(new CancellationTokenSource());
            entry.Initialize(callerCancellation);
            return entry;
        }

        internal static void ClearPoolForTests()
        {
            if (_threadLocalSpare is { } local)
            {
                _threadLocalSpare = null;
                local._source.Dispose();
            }
            lock (PoolGate)
            {
                while (_poolCount > 0)
                {
                    var item = Pool[--_poolCount];
                    Pool[_poolCount] = null;
                    item?._source.Dispose();
                }
            }
        }

        private SubmissionCancellation(CancellationTokenSource source) => _source = source;

        private void Initialize(CancellationToken callerCancellation)
        {
            Volatile.Write(ref _disposed, 0);
            _callerCancellation = callerCancellation;
            _callerRegistration = callerCancellation.CanBeCanceled
                ? callerCancellation.UnsafeRegister(
                    static state => ((SubmissionCancellation)state!).CancelForCaller(),
                    this
                )
                : default;
        }

        internal CancellationToken Token => _source.Token;

        internal bool DrainCancellationStarted => Volatile.Read(ref _drainCancellationStarted) != 0;

        internal bool DrainCancellationIssued => Volatile.Read(ref _drainCancellationIssued) != 0;

        internal Task DrainCancellation => DrainCancellationCompletion.Task;

        internal void MarkBackpressured() => Interlocked.Exchange(ref _backpressured, 1);

        internal void SetAdmission(Task admitted)
        {
            MarkBackpressured();
            Volatile.Write(ref _admitted, admitted);
        }

        internal void BeginDrainCancellation() =>
            Interlocked.Exchange(ref _drainCancellationStarted, 1);

        internal void CancelForDrain()
        {
            var admitted = Volatile.Read(ref _admitted);
            try
            {
                if (admitted is { IsCompleted: false })
                {
                    Interlocked.Exchange(ref _drainCancellationIssued, 1);
                    _source.Cancel();
                }
            }
            catch (AggregateException)
            {
                // The submission is withdrawn even if a cancellation callback fails.
            }
            catch (ObjectDisposedException)
            {
                // The submission already finished, so there is nothing to withdraw.
            }
            finally
            {
                DrainCancellationCompletion.TrySetResult();
            }
        }

        internal void CancelForCaller()
        {
            try
            {
                _source.Cancel();
            }
            catch (AggregateException)
            {
                // The caller cancellation has already withdrawn the submission.
            }
            catch (ObjectDisposedException)
            {
                // The submission already finished, so there is nothing to withdraw.
            }
        }

        internal async Task<bool> WasCanceledByDrainAsync(
            Task admitted,
            CancellationToken cancellationToken
        )
        {
            if (!DrainCancellationStarted)
                return false;
            await DrainCancellation.ConfigureAwait(false);
            await admitted
                .ContinueWith(
                    static _ => { },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                )
                .ConfigureAwait(false);
            return DrainCancellationIssued
                && admitted.IsCanceled
                && !cancellationToken.IsCancellationRequested;
        }

        public void Dispose() => Release(false);

        internal void Complete() => Release(true);

        private void Release(bool canRecycle)
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
                return;
            if (_callerCancellation.IsCancellationRequested)
                CancelForCaller();
            _callerRegistration.Dispose();
            _callerRegistration = default;
            _callerCancellation = default;
            // Only immediately accepted (SubmitResult.Ok) submissions may return to the pool.
            // Any submission that entered backpressure is discarded even when it succeeds, so
            // a drain snapshot can never cancel a later submission reusing this object.
            // Recycling also requires the binding registration to be unregistered first
            // (CompletionOwner.Finish unregisters before settling Admitted/Reply).
            if (
                canRecycle
                && Volatile.Read(ref _backpressured) == 0
                && !DrainCancellationStarted
                && _drainCancellation is null
                && Volatile.Read(ref _admitted) is null
                && _source.TryReset()
            )
            {
                if (_threadLocalSpare is null)
                {
                    _threadLocalSpare = this;
                    return;
                }
                lock (PoolGate)
                {
                    if (_poolCount < Pool.Length)
                    {
                        Pool[_poolCount++] = this;
                        return;
                    }
                }
            }
            _source.Dispose();
        }

        private TaskCompletionSource DrainCancellationCompletion =>
            LazyInitializer.EnsureInitialized(
                ref _drainCancellation,
                static () =>
                    new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
            );
    }

    private const int ClosedBit = int.MinValue;
    private const int DefaultPeerWeight = 100;
    private const int MaxUnsolicitedDrainPerPoll = 64;
    private const nuint DealerSlot = 1;
    private const nuint MonitorSlot = 2;

    private readonly ZLinkChannelName _channelName;
    private readonly IDealerSocket _dealer;
    private readonly ISocketMonitor _monitor;
    private readonly ZLinkProcessExecutionPool.ReceiveSource _receiveSource;
    private readonly TimeProvider _time;
    private readonly CancellationToken _stopToken;
    private readonly CancellationTokenSource _receiveStop;
    private readonly ZLinkReceiveSocketOwner _receiveOwner;
    private readonly ZLinkStateLane _lane = new();
    private readonly ZLinkRequestDeadlineIndex _requestDeadlines;
    private readonly List<string> _manualEndpoints = [];
    private readonly Dictionary<string, ZLinkClientServerServerDescriptor> _automaticByEndpoint =
        new(StringComparer.Ordinal);
    private readonly HashSet<string> _connectedEndpoints = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ConnectionAttemptState> _attemptsByEndpoint = new(
        StringComparer.Ordinal
    );
    private readonly Dictionary<string, EndpointMonitorState> _monitorByEndpoint = new(
        StringComparer.Ordinal
    );
    private LocalServerInfo? _localServer;
    private string? _mergedLocalManualEndpoint;
    private bool _disposing;
    private int _submitState;
    private TaskCompletionSource? _submitsDrained;
    private readonly ZLinkSentRequests _sentRequests = new();
    private IDisposable? _manualConnectionAttachment;
    private Task? _disposeTask;
    private int _monitorDisposed;
    private int _receiveStopDisposed;
    private readonly ZLinkMessageFlowTracer? _flow;
    private readonly IZLinkRuntimeFailureReporter _errorSink;
    private readonly ILogger? _logger;
    private readonly ZLinkDispatchErrorReporter? _dispatchErrors;

    private sealed class OutboundDrainSignalBox(CancellationToken token)
    {
        public CancellationToken Token { get; } = token;
    }

    private interface IBackpressuredRequestNode
    {
        IBackpressuredRequestNode? ActivePrev { get; set; }
        IBackpressuredRequestNode? ActiveNext { get; set; }
        bool InActiveList { get; set; }
        void FailForShutdown();
    }

    private readonly object _outboundDrainGate = new();
    private readonly HashSet<SubmissionCancellation> _backpressuredSubmissions = [];
    private IBackpressuredRequestNode? _activeBackpressuredHead;
    private IBackpressuredRequestNode? _activeBackpressuredTail;
    private bool _stopRequested;
    private CancellationToken _outboundDrainingSignal;
    private CancellationTokenRegistration _outboundDrainingRegistration;
    private CancellationTokenRegistration _stopTokenRegistration;
    private OutboundDrainSignalBox? _publishedDrainSignal;
    private CancellationTokenSource _activeSendDrainEpoch = new();
    private bool _hasOutboundDrainingSignal;
    private bool _outboundDrainDisposed;
    private bool _observingOutboundDrain;
    private bool _checkingOutboundDrain;
    private long _outboundDrainSignalGeneration;
    private long _outboundDrainRevision;

    // Monitoring subscribers use this edge notification to request a fresh snapshot.
    internal event Action? StateChanged;

    internal ZLinkClientServerClientRuntime(
        string channelName,
        IZLinkBackendRuntimeContext context,
        IZLinkSocketConfig socketConfig,
        CancellationToken stopToken,
        IZLinkRuntimeFailureReporter errorSink,
        ZLinkRuntimeTaskRunner taskRunner,
        ZLinkMessageFlowTracer? flow = null,
        TimeProvider? timeProvider = null,
        ILogger? logger = null,
        ZLinkDispatchErrorReporter? dispatchErrors = null
    )
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(socketConfig);
        ArgumentNullException.ThrowIfNull(errorSink);
        ArgumentNullException.ThrowIfNull(taskRunner);

        _channelName = ZLinkChannelName.FromBoundary(channelName, nameof(channelName));
        _stopToken = stopToken;
        _errorSink = errorSink;
        _flow = flow;
        _time = timeProvider ?? TimeProvider.System;
        _logger = logger;
        _dispatchErrors = dispatchErrors;
        _requestDeadlines = new(_lane, _time, _errorSink);
        _receiveStop = CancellationTokenSource.CreateLinkedTokenSource(stopToken);
        if (stopToken.CanBeCanceled)
        {
            _stopTokenRegistration = stopToken.UnsafeRegister(
                static state => ((ZLinkClientServerClientRuntime)state!).OnStopRequested(),
                this
            );
        }

        IDealerSocket? dealer = null;
        ISocketMonitor? monitor = null;
        ZLinkProcessExecutionPool.ReceiveSource? receiveSource = null;
        try
        {
            dealer = context.CreateDealerSocket();
            ZLinkChannelBundleFactory.ApplySocketConfig(dealer.Options, socketConfig);
            ZLinkChannelBundleFactory.ApplyClientServerTcpLiveness(dealer.Options);
            dealer.SetRoutingId(RoutingId.From(Guid.NewGuid()));
            dealer.Options.Immediate = true;
            dealer.Options.Linger = TimeSpan.Zero;
            dealer.Options.Probe = false;

            monitor = dealer.MonitorOpen(
                SocketEvent.ConnectionReady
                    | SocketEvent.Disconnected
                    | SocketEvent.PeerWeightChanged
            );

            receiveSource = ZLinkProcessExecutionPool.CreateReceiveSource();
            receiveSource.Add(
                dealer,
                PollEventFlags.PollIn | PollEventFlags.PollCompletion | PollEventFlags.PollConnect,
                DealerSlot
            );
            receiveSource.Add(monitor, PollEventFlags.PollIn, MonitorSlot);
            // Ensure PollCompletion is registered with the poller before returning so
            // immediate async Send/Request submissions never observe InvalidState.
            receiveSource.WaitRegistered();

            _dealer = dealer;
            _monitor = monitor;
            _receiveSource = receiveSource;
            _receiveOwner = new ZLinkReceiveSocketOwner(CloseResourcesAsync);
            using (ExecutionContext.SuppressFlow())
                _receiveOwner.Start(
                    taskRunner,
                    $"client-server-client:{_channelName}",
                    _ => RunReceiveLoopAsync(_receiveStop.Token)
                );
        }
        catch
        {
            if (receiveSource is not null)
                receiveSource.DisposeAsync().AsTask().GetAwaiter().GetResult();
            monitor?.Dispose();
            dealer?.Dispose();
            _receiveStop.Dispose();
            DisposeOutboundDrainTracking();
            throw;
        }
    }

    internal void OwnManualConnectionAttachment(IDisposable attachment)
    {
        ArgumentNullException.ThrowIfNull(attachment);
        var (previous, dispose) = RunState(() =>
        {
            if (_disposing)
                return ((IDisposable?)null, true);
            var replaced = _manualConnectionAttachment;
            _manualConnectionAttachment = attachment;
            return (replaced, false);
        });
        previous?.Dispose();
        if (!dispose)
            return;
        attachment.Dispose();
        throw new ObjectDisposedException(nameof(ZLinkClientServerClientRuntime));
    }

    internal void AddManual(string endpoint)
    {
        var normalized = ZLinkEndpointNotation.Normalize(endpoint);
        var changed = RunState(() =>
        {
            if (_disposing)
                throw new ObjectDisposedException(nameof(ZLinkClientServerClientRuntime));
            if (_manualEndpoints.Contains(normalized, StringComparer.Ordinal))
                return false;
            _manualEndpoints.Add(normalized);
            try
            {
                return ReconcileEndpointsOnLane(manualEndpointToPropagate: normalized);
            }
            catch
            {
                _manualEndpoints.Remove(normalized);
                try
                {
                    _ = ReconcileEndpointsOnLane(manualEndpointToPropagate: null);
                }
                catch (Exception rollbackError)
                {
                    _errorSink.ReportRuntimeTaskException(
                        $"client-server-client-rollback:{_channelName}",
                        rollbackError
                    );
                }
                throw;
            }
        });
        if (changed)
            NotifyStateChanged();
    }

    internal void RemoveManual(string endpoint)
    {
        var normalized = ZLinkEndpointNotation.Normalize(endpoint);
        var changed = RunState(() =>
        {
            if (_disposing)
                return false;
            var index = _manualEndpoints.FindIndex(ep =>
                StringComparer.Ordinal.Equals(ep, normalized)
            );
            if (index < 0)
                return false;
            _manualEndpoints.RemoveAt(index);
            return ReconcileEndpointsOnLane(
                manualEndpointToPropagate: null,
                removedManualEndpoint: normalized
            );
        });
        if (changed)
            NotifyStateChanged();
    }

    internal async ValueTask SetLocalServerAsync(
        ZLinkClientServerServerIdentity identity,
        bool connectByDefault
    )
    {
        var info = new LocalServerInfo(
            identity.ServerRid,
            identity.LifecycleGeneration,
            identity.AdvertisedEndpoint,
            identity.BoundEndpoint,
            connectByDefault
        );
        var changed = await _lane
            .RunAsync(() =>
            {
                if (_disposing)
                    return false;
                _localServer = info;
                return ReconcileEndpointsOnLane(manualEndpointToPropagate: null);
            })
            .ConfigureAwait(false);
        if (changed)
            NotifyStateChanged();
    }

    internal async ValueTask ReplaceAutomaticAsync(
        IReadOnlyList<ZLinkClientServerServerDescriptor> descriptors,
        bool retainMissingEndpoints = false
    )
    {
        var changed = await _lane
            .RunAsync(() =>
            {
                if (_disposing)
                    return false;
                var next = new Dictionary<string, ZLinkClientServerServerDescriptor>(
                    StringComparer.Ordinal
                );
                foreach (var descriptor in descriptors)
                {
                    var normalized = ZLinkEndpointNotation.Normalize(descriptor.Endpoint);
                    if (normalized.Length == 0)
                        continue;
                    if (
                        !next.TryGetValue(normalized, out var existing)
                        || descriptor.DescriptorRevision >= existing.DescriptorRevision
                    )
                        next[normalized] = descriptor with { Endpoint = normalized };
                }
                if (retainMissingEndpoints)
                    foreach (var (endpoint, descriptor) in _automaticByEndpoint)
                        next.TryAdd(endpoint, descriptor);

                HashSet<string>? removedAutomaticEndpoints = null;
                foreach (var endpoint in _automaticByEndpoint.Keys)
                    if (!next.ContainsKey(endpoint))
                        (
                            removedAutomaticEndpoints ??= new HashSet<string>(
                                StringComparer.Ordinal
                            )
                        ).Add(endpoint);
                foreach (var endpoint in next.Keys)
                    if (_monitorByEndpoint.TryGetValue(endpoint, out var monitor))
                        monitor.RetainAfterAutomaticRemoval = false;

                var descriptorsChanged = next.Count != _automaticByEndpoint.Count;
                if (!descriptorsChanged)
                {
                    foreach (var (endpoint, desc) in next)
                    {
                        if (
                            !_automaticByEndpoint.TryGetValue(endpoint, out var previous)
                            || previous.ServerRid != desc.ServerRid
                            || previous.LifecycleGeneration != desc.LifecycleGeneration
                            || previous.DescriptorRevision != desc.DescriptorRevision
                            || previous.State != desc.State
                            || previous.Weight != desc.Weight
                        )
                        {
                            descriptorsChanged = true;
                            break;
                        }
                    }
                }

                _automaticByEndpoint.Clear();
                foreach (var (endpoint, desc) in next)
                    _automaticByEndpoint[endpoint] = desc;

                var reconciled = ReconcileEndpointsOnLane(
                    manualEndpointToPropagate: null,
                    removedAutomaticEndpoints: removedAutomaticEndpoints
                );
                return descriptorsChanged || reconciled;
            })
            .ConfigureAwait(false);
        if (changed)
            NotifyStateChanged();
    }

    private readonly struct SendRecordAttempt
    {
        internal readonly ZLinkOneWaySubmitResult ImmediateResult;
        internal readonly Task? Admitted;
        internal readonly string? SentPacketName;
        internal readonly SubmissionCancellation? SubmissionCancellation;
        internal readonly CancellationToken EpochToken;

        internal bool IsCompleted => Admitted is null;

        private SendRecordAttempt(ZLinkOneWaySubmitResult immediateResult)
        {
            ImmediateResult = immediateResult;
        }

        private SendRecordAttempt(
            Task admitted,
            string? sentPacketName,
            SubmissionCancellation? submissionCancellation,
            CancellationToken epochToken
        )
        {
            Admitted = admitted;
            SentPacketName = sentPacketName;
            SubmissionCancellation = submissionCancellation;
            EpochToken = epochToken;
        }

        internal static SendRecordAttempt Completed(ZLinkOneWaySubmitResult result) => new(result);

        internal static SendRecordAttempt Backpressured(
            Task admitted,
            string? sentPacketName,
            SubmissionCancellation submissionCancellation
        ) => new(admitted, sentPacketName, submissionCancellation, default);

        internal static SendRecordAttempt BackpressuredShared(
            Task admitted,
            string? sentPacketName,
            CancellationToken epochToken
        ) => new(admitted, sentPacketName, null, epochToken);
    }

    private SendRecordAttempt TrySubmitSendRecord(
        Message record,
        CancellationToken cancellationToken
    )
    {
        if (
            cancellationToken.IsCancellationRequested
            || _stopToken.IsCancellationRequested
            || !TryEnterSubmit()
        )
        {
            record.Dispose();
            return SendRecordAttempt.Completed(
                new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown)
            );
        }

        var useSharedEpoch =
            !cancellationToken.CanBeCanceled || cancellationToken.Equals(_stopToken);
        SubmissionCancellation? submissionCancellation = null;
        CancellationToken submitToken;
        if (useSharedEpoch)
        {
            submitToken = Volatile.Read(ref _activeSendDrainEpoch).Token;
        }
        else
        {
            submissionCancellation = SubmissionCancellation.ForSubmission(cancellationToken);
            submitToken = submissionCancellation.Token;
        }

        string? sentPacketName = null;
        SendSubmission submission;
        try
        {
            if (_flow?.Enabled(ZLinkMessageFlowOutcome.Sent) == true)
                sentPacketName = TryReadRecordHeader(record)?.MessageName;
            submission = _dealer.Send().Message(record).Async(submitToken);
        }
        catch (ZlinkSubmitException error)
        {
            submissionCancellation?.Dispose();
            return SendRecordAttempt.Completed(MapSendSubmitFailure(error));
        }
        catch (ObjectDisposedException)
        {
            submissionCancellation?.Dispose();
            return SendRecordAttempt.Completed(
                new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown)
            );
        }
        catch (OperationCanceledException)
            when (cancellationToken.IsCancellationRequested
                || _stopToken.IsCancellationRequested
                || submitToken.IsCancellationRequested
            )
        {
            submissionCancellation?.Dispose();
            return SendRecordAttempt.Completed(
                new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown)
            );
        }
        catch
        {
            submissionCancellation?.Dispose();
            throw;
        }
        finally
        {
            ExitSubmit();
            record.Dispose();
        }

        if (submission.Result == SubmitResult.Ok)
        {
            submissionCancellation?.Complete();
            TraceSentSend(sentPacketName);
            return SendRecordAttempt.Completed(
                new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted)
            );
        }

        return submissionCancellation is not null
            ? SendRecordAttempt.Backpressured(
                submission.Admitted,
                sentPacketName,
                submissionCancellation
            )
            : SendRecordAttempt.BackpressuredShared(
                submission.Admitted,
                sentPacketName,
                submitToken
            );
    }

    internal ValueTask<ZLinkOneWaySubmitResult> SendRecordAsync(
        Message record,
        CancellationToken cancellationToken,
        CancellationToken outboundDrainingToken = default
    )
    {
        var attempt = TrySubmitSendRecord(record, cancellationToken);
        if (attempt.IsCompleted)
            return ValueTask.FromResult(attempt.ImmediateResult);

        return attempt.SubmissionCancellation is not null
            ? AwaitBackpressuredSendAsync(
                attempt.Admitted!,
                attempt.SentPacketName,
                cancellationToken,
                outboundDrainingToken,
                attempt.SubmissionCancellation
            )
            : AwaitBackpressuredSharedSendAsync(
                attempt.Admitted!,
                attempt.SentPacketName,
                cancellationToken,
                outboundDrainingToken,
                attempt.EpochToken
            );
    }

    internal async ValueTask<ZLinkOneWaySubmitResult> AwaitBackpressuredSharedSendAsync(
        Task admitted,
        string? sentPacketName,
        CancellationToken cancellationToken,
        CancellationToken outboundDrainingToken,
        CancellationToken epochToken
    )
    {
        try
        {
            if (!admitted.IsCompleted)
            {
                var published = Volatile.Read(ref _publishedDrainSignal);
                if (
                    published is null
                    || !published.Token.Equals(outboundDrainingToken)
                    || outboundDrainingToken.IsCancellationRequested
                )
                {
                    EnsureOutboundDrainSignalTracked(outboundDrainingToken);
                }
            }
            await admitted.ConfigureAwait(false);
            TraceSentSend(sentPacketName);
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        catch (ZlinkSubmitException error)
        {
            return MapSendSubmitFailure(error);
        }
        catch (ObjectDisposedException)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
        catch (OperationCanceledException)
            when (cancellationToken.IsCancellationRequested
                || _stopToken.IsCancellationRequested
                || epochToken.IsCancellationRequested
            )
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
    }

    internal ValueTask SendRecordAcceptedAsync(
        Message record,
        CancellationToken cancellationToken,
        CancellationToken outboundDrainingToken,
        string operationName
    )
    {
        var attempt = TrySubmitSendRecord(record, cancellationToken);
        if (attempt.IsCompleted)
            return attempt.ImmediateResult.Status == ZLinkOneWaySubmitStatus.Submitted
                ? ValueTask.CompletedTask
                : FailOneWayOutcome(attempt.ImmediateResult, operationName);

        return attempt.SubmissionCancellation is not null
            ? AwaitBackpressuredSendAcceptedAsync(
                attempt.Admitted!,
                attempt.SentPacketName,
                cancellationToken,
                outboundDrainingToken,
                attempt.SubmissionCancellation,
                operationName
            )
            : AwaitBackpressuredSharedSendAcceptedAsync(
                attempt.Admitted!,
                attempt.SentPacketName,
                cancellationToken,
                outboundDrainingToken,
                attempt.EpochToken,
                operationName
            );
    }

    internal async ValueTask AwaitBackpressuredSharedSendAcceptedAsync(
        Task admitted,
        string? sentPacketName,
        CancellationToken cancellationToken,
        CancellationToken outboundDrainingToken,
        CancellationToken epochToken,
        string operationName
    )
    {
        try
        {
            if (!admitted.IsCompleted)
            {
                var published = Volatile.Read(ref _publishedDrainSignal);
                if (
                    published is null
                    || !published.Token.Equals(outboundDrainingToken)
                    || outboundDrainingToken.IsCancellationRequested
                )
                {
                    EnsureOutboundDrainSignalTracked(outboundDrainingToken);
                }
            }
            await admitted.ConfigureAwait(false);
            TraceSentSend(sentPacketName);
        }
        catch (ZlinkSubmitException error)
        {
            ZLinkOneWaySubmitOutcome.EnsureAccepted(MapSendSubmitFailure(error), operationName);
        }
        catch (ObjectDisposedException)
        {
            ZLinkOneWaySubmitOutcome.EnsureAccepted(
                new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown),
                operationName
            );
        }
        catch (OperationCanceledException)
            when (cancellationToken.IsCancellationRequested
                || _stopToken.IsCancellationRequested
                || epochToken.IsCancellationRequested
            )
        {
            ZLinkOneWaySubmitOutcome.EnsureAccepted(
                new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown),
                operationName
            );
        }
    }

    internal async ValueTask AwaitBackpressuredSendAcceptedAsync(
        Task admitted,
        string? sentPacketName,
        CancellationToken cancellationToken,
        CancellationToken outboundDrainingToken,
        SubmissionCancellation submissionCancellation,
        string operationName
    )
    {
        submissionCancellation.MarkBackpressured();
        try
        {
            if (!admitted.IsCompleted)
            {
                TrackBackpressuredSubmission(
                    submissionCancellation,
                    admitted,
                    outboundDrainingToken
                );
                bool removed;
                try
                {
                    // Classify drain cancellation before observing the admission outcome.
                    await admitted.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                }
                finally
                {
                    removed = TryRemoveBackpressuredSubmission(submissionCancellation);
                }
                if (
                    !removed
                    && await submissionCancellation
                        .WasCanceledByDrainAsync(admitted, cancellationToken)
                        .ConfigureAwait(false)
                )
                {
                    ZLinkOneWaySubmitOutcome.EnsureAccepted(
                        new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown),
                        operationName
                    );
                    return;
                }
            }
            await admitted.ConfigureAwait(false);
            TraceSentSend(sentPacketName);
        }
        catch (ZlinkSubmitException error)
        {
            ZLinkOneWaySubmitOutcome.EnsureAccepted(MapSendSubmitFailure(error), operationName);
        }
        catch (ObjectDisposedException)
        {
            ZLinkOneWaySubmitOutcome.EnsureAccepted(
                new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown),
                operationName
            );
        }
        catch (OperationCanceledException)
            when (cancellationToken.IsCancellationRequested || _stopToken.IsCancellationRequested)
        {
            ZLinkOneWaySubmitOutcome.EnsureAccepted(
                new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown),
                operationName
            );
        }
        finally
        {
            submissionCancellation.Dispose();
        }
    }

    private static ValueTask FailOneWayOutcome(
        ZLinkOneWaySubmitResult result,
        string operationName
    )
    {
        try
        {
            ZLinkOneWaySubmitOutcome.EnsureAccepted(result, operationName);
            return ValueTask.CompletedTask;
        }
        catch (Exception error)
        {
            return ValueTask.FromException(error);
        }
    }

    internal async ValueTask<ZLinkOneWaySubmitResult> AwaitBackpressuredSendAsync(
        Task admitted,
        string? sentPacketName,
        CancellationToken cancellationToken,
        CancellationToken outboundDrainingToken,
        SubmissionCancellation submissionCancellation
    )
    {
        submissionCancellation.MarkBackpressured();
        try
        {
            if (!admitted.IsCompleted)
            {
                TrackBackpressuredSubmission(
                    submissionCancellation,
                    admitted,
                    outboundDrainingToken
                );
                bool removed;
                try
                {
                    // Classify drain cancellation before observing the admission outcome.
                    await admitted.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                }
                finally
                {
                    removed = TryRemoveBackpressuredSubmission(submissionCancellation);
                }
                if (
                    !removed
                    && await submissionCancellation
                        .WasCanceledByDrainAsync(admitted, cancellationToken)
                        .ConfigureAwait(false)
                )
                    return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
            }
            await admitted.ConfigureAwait(false);
            TraceSentSend(sentPacketName);
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        catch (ZlinkSubmitException error)
        {
            return MapSendSubmitFailure(error);
        }
        catch (ObjectDisposedException)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
        catch (OperationCanceledException)
            when (cancellationToken.IsCancellationRequested || _stopToken.IsCancellationRequested)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
        finally
        {
            submissionCancellation.Dispose();
        }
    }

    private bool HasReadyWeightedServer() =>
        SnapshotConnections().Any(static server => server.Ready && server.Weight > 0);

    internal CancellationToken ActiveSendDrainEpochTokenForTest =>
        Volatile.Read(ref _activeSendDrainEpoch).Token;

    internal void CancelActiveSendDrainEpochForTest() =>
        Volatile.Read(ref _activeSendDrainEpoch).Cancel();

    private void EnsureOutboundDrainSignalTracked(CancellationToken outboundDrainingToken)
    {
        CancellationTokenRegistration previousRegistration = default;
        var register = false;
        long registrationGeneration = 0;
        var check = false;
        lock (_outboundDrainGate)
        {
            UpdateOutboundDrainSignalUnderLock(
                outboundDrainingToken,
                ref previousRegistration,
                ref register,
                ref registrationGeneration,
                ref check
            );
        }
        CompleteOutboundDrainRegistration(
            outboundDrainingToken,
            previousRegistration,
            register,
            registrationGeneration,
            check
        );
    }

    private void TrackBackpressuredSubmission(
        SubmissionCancellation submissionCancellation,
        Task admitted,
        CancellationToken outboundDrainingToken
    )
    {
        submissionCancellation.SetAdmission(admitted);
        CancellationTokenRegistration previousRegistration = default;
        var register = false;
        long registrationGeneration = 0;
        var check = false;
        lock (_outboundDrainGate)
        {
            UpdateOutboundDrainSignalUnderLock(
                outboundDrainingToken,
                ref previousRegistration,
                ref register,
                ref registrationGeneration,
                ref check
            );
            _backpressuredSubmissions.Add(submissionCancellation);
            if (_checkingOutboundDrain)
                _outboundDrainRevision++;
        }
        CompleteOutboundDrainRegistration(
            outboundDrainingToken,
            previousRegistration,
            register,
            registrationGeneration,
            check
        );
    }

    private void UpdateOutboundDrainSignalUnderLock(
        CancellationToken outboundDrainingToken,
        ref CancellationTokenRegistration previousRegistration,
        ref bool register,
        ref long registrationGeneration,
        ref bool check
    )
    {
        var incomingIsStale =
            _hasOutboundDrainingSignal
            && outboundDrainingToken.IsCancellationRequested
            && _outboundDrainingSignal.CanBeCanceled
            && !_outboundDrainingSignal.IsCancellationRequested;
        if (!_hasOutboundDrainingSignal)
        {
            _outboundDrainingSignal = outboundDrainingToken;
            _hasOutboundDrainingSignal = true;
            Volatile.Write(
                ref _publishedDrainSignal,
                new OutboundDrainSignalBox(outboundDrainingToken)
            );
            if (outboundDrainingToken.CanBeCanceled && !_outboundDrainDisposed)
            {
                registrationGeneration = ++_outboundDrainSignalGeneration;
                register = !outboundDrainingToken.IsCancellationRequested;
            }
        }
        else if (
            !incomingIsStale
            && outboundDrainingToken.CanBeCanceled
            && !_outboundDrainingSignal.Equals(outboundDrainingToken)
        )
        {
            previousRegistration = _outboundDrainingRegistration;
            _outboundDrainingRegistration = default;
            _outboundDrainingSignal = outboundDrainingToken;
            Volatile.Write(
                ref _publishedDrainSignal,
                new OutboundDrainSignalBox(outboundDrainingToken)
            );
            registrationGeneration = ++_outboundDrainSignalGeneration;
            _outboundDrainRevision++;
            if (!outboundDrainingToken.IsCancellationRequested)
                StopOutboundDrainObservationUnderLock();
            if (!_outboundDrainDisposed)
                register = !outboundDrainingToken.IsCancellationRequested;
        }

        if (_outboundDrainingSignal.IsCancellationRequested && !_outboundDrainDisposed)
        {
            StartOutboundDrainObservationUnderLock();
            check = true;
        }
    }

    private void CompleteOutboundDrainRegistration(
        CancellationToken outboundDrainingToken,
        CancellationTokenRegistration previousRegistration,
        bool register,
        long registrationGeneration,
        bool check
    )
    {
        previousRegistration.Dispose();
        if (register)
        {
            var registration = outboundDrainingToken.UnsafeRegister(
                static state => ((ZLinkClientServerClientRuntime)state!).OnOutboundDraining(),
                this
            );
            var disposeStale = false;
            lock (_outboundDrainGate)
            {
                if (
                    !_outboundDrainDisposed
                    && _outboundDrainSignalGeneration == registrationGeneration
                )
                    _outboundDrainingRegistration = registration;
                else
                    disposeStale = true;
            }
            if (disposeStale)
                registration.Dispose();
        }
        if (check)
            CheckOutboundDrainWaiters();
    }

    private bool TryRemoveBackpressuredSubmission(SubmissionCancellation submissionCancellation)
    {
        lock (_outboundDrainGate)
        {
            return _backpressuredSubmissions.Remove(submissionCancellation);
        }
    }

    private void OnOutboundDraining()
    {
        lock (_outboundDrainGate)
        {
            if (
                _outboundDrainDisposed
                || !_hasOutboundDrainingSignal
                || !_outboundDrainingSignal.IsCancellationRequested
            )
                return;
            StartOutboundDrainObservationUnderLock();
        }
        CheckOutboundDrainWaiters();
    }

    private bool TryRegisterActiveBackpressuredRequest(
        IBackpressuredRequestNode node,
        SubmissionCancellation? drainSubmission,
        Task? admitted,
        CancellationToken outboundDrainingToken
    )
    {
        if (drainSubmission is not null)
            drainSubmission.SetAdmission(admitted!);
        CancellationTokenRegistration previousRegistration = default;
        var register = false;
        long registrationGeneration = 0;
        var check = false;
        lock (_outboundDrainGate)
        {
            if (_stopRequested || _stopToken.IsCancellationRequested || _outboundDrainDisposed)
                return false;
            node.ActivePrev = _activeBackpressuredTail;
            node.ActiveNext = null;
            if (_activeBackpressuredTail is null)
                _activeBackpressuredHead = node;
            else
                _activeBackpressuredTail.ActiveNext = node;
            _activeBackpressuredTail = node;
            node.InActiveList = true;
            if (drainSubmission is not null)
            {
                UpdateOutboundDrainSignalUnderLock(
                    outboundDrainingToken,
                    ref previousRegistration,
                    ref register,
                    ref registrationGeneration,
                    ref check
                );
                _backpressuredSubmissions.Add(drainSubmission);
                if (_checkingOutboundDrain)
                    _outboundDrainRevision++;
            }
        }
        if (drainSubmission is not null)
        {
            CompleteOutboundDrainRegistration(
                outboundDrainingToken,
                previousRegistration,
                register,
                registrationGeneration,
                check
            );
        }
        return true;
    }

    private void UnregisterActiveBackpressuredRequest(
        IBackpressuredRequestNode node,
        SubmissionCancellation? drainSubmission
    )
    {
        lock (_outboundDrainGate)
        {
            if (node.InActiveList)
            {
                if (node.ActivePrev is { } prev)
                    prev.ActiveNext = node.ActiveNext;
                else
                    _activeBackpressuredHead = node.ActiveNext;
                if (node.ActiveNext is { } next)
                    next.ActivePrev = node.ActivePrev;
                else
                    _activeBackpressuredTail = node.ActivePrev;
                node.ActivePrev = null;
                node.ActiveNext = null;
                node.InActiveList = false;
            }
            if (drainSubmission is not null)
                _backpressuredSubmissions.Remove(drainSubmission);
        }
    }

    private IBackpressuredRequestNode? DetachAllActiveBackpressuredRequestsUnderLock()
    {
        var head = _activeBackpressuredHead;
        _activeBackpressuredHead = null;
        _activeBackpressuredTail = null;
        for (var node = head; node is not null; node = node.ActiveNext)
            node.InActiveList = false;
        return head;
    }

    private static void FailActiveBackpressuredRequestsForShutdown(IBackpressuredRequestNode? head)
    {
        while (head is not null)
        {
            var next = head.ActiveNext;
            head.ActivePrev = null;
            head.ActiveNext = null;
            head.FailForShutdown();
            head = next;
        }
    }

    private void OnStopRequested()
    {
        CancellationTokenSource epochToCancel;
        IBackpressuredRequestNode? activeHead;
        lock (_outboundDrainGate)
        {
            _stopRequested = true;
            epochToCancel = _activeSendDrainEpoch;
            activeHead = DetachAllActiveBackpressuredRequestsUnderLock();
        }
        epochToCancel.Cancel();
        FailActiveBackpressuredRequestsForShutdown(activeHead);
    }

    private void StartOutboundDrainObservationUnderLock()
    {
        if (_observingOutboundDrain)
            return;
        _observingOutboundDrain = true;
        StateChanged += OnClientServerStateChanged;
    }

    private void StopOutboundDrainObservationUnderLock()
    {
        if (!_observingOutboundDrain)
            return;
        _observingOutboundDrain = false;
        StateChanged -= OnClientServerStateChanged;
    }

    private void DisposeOutboundDrainTracking()
    {
        CancellationTokenRegistration drainRegistration;
        CancellationTokenRegistration stopRegistration;
        CancellationTokenSource epochToCancel;
        IBackpressuredRequestNode? activeHead;
        lock (_outboundDrainGate)
        {
            _outboundDrainDisposed = true;
            _stopRequested = true;
            _outboundDrainSignalGeneration++;
            _outboundDrainRevision++;
            drainRegistration = _outboundDrainingRegistration;
            _outboundDrainingRegistration = default;
            stopRegistration = _stopTokenRegistration;
            _stopTokenRegistration = default;
            epochToCancel = _activeSendDrainEpoch;
            activeHead = DetachAllActiveBackpressuredRequestsUnderLock();
            StopOutboundDrainObservationUnderLock();
        }
        drainRegistration.Dispose();
        stopRegistration.Dispose();
        epochToCancel.Cancel();
        FailActiveBackpressuredRequestsForShutdown(activeHead);
    }

    private void OnClientServerStateChanged() => CheckOutboundDrainWaiters();

    private void CheckOutboundDrainWaiters()
    {
        lock (_outboundDrainGate)
        {
            if (
                _outboundDrainDisposed
                || !_hasOutboundDrainingSignal
                || !_outboundDrainingSignal.IsCancellationRequested
            )
                return;
            if (_checkingOutboundDrain)
            {
                _outboundDrainRevision++;
                return;
            }
            _checkingOutboundDrain = true;
        }

        var finished = false;
        try
        {
            while (true)
            {
                long seen;
                lock (_outboundDrainGate)
                {
                    if (
                        _outboundDrainDisposed
                        || !_hasOutboundDrainingSignal
                        || !_outboundDrainingSignal.IsCancellationRequested
                    )
                    {
                        _checkingOutboundDrain = false;
                        finished = true;
                        return;
                    }
                    seen = _outboundDrainRevision;
                }
                var hasReadyWeightedServer = HasReadyWeightedServer();

                SubmissionCancellation[]? drained = null;
                CancellationTokenSource? epochToCancel = null;
                lock (_outboundDrainGate)
                {
                    if (_outboundDrainRevision != seen)
                        continue;
                    if (
                        _outboundDrainDisposed
                        || !_hasOutboundDrainingSignal
                        || !_outboundDrainingSignal.IsCancellationRequested
                        || hasReadyWeightedServer
                    )
                    {
                        _checkingOutboundDrain = false;
                        finished = true;
                        return;
                    }
                    if (_backpressuredSubmissions.Count > 0)
                    {
                        drained = [.. _backpressuredSubmissions];
                        _backpressuredSubmissions.Clear();
                        foreach (var submission in drained)
                            submission.BeginDrainCancellation();
                    }
                    // Install a fresh epoch first, then cancel the previous epoch outside the lock.
                    epochToCancel = _activeSendDrainEpoch;
                    if (!_stopToken.IsCancellationRequested)
                        Volatile.Write(ref _activeSendDrainEpoch, new CancellationTokenSource());
                }
                if (drained is not null)
                {
                    foreach (var submission in drained)
                        submission.CancelForDrain();
                }
                epochToCancel?.Cancel();

                lock (_outboundDrainGate)
                {
                    if (_backpressuredSubmissions.Count == 0 && _outboundDrainRevision == seen)
                    {
                        _checkingOutboundDrain = false;
                        finished = true;
                        return;
                    }
                    _outboundDrainRevision++;
                }
            }
        }
        finally
        {
            if (!finished)
                lock (_outboundDrainGate)
                    _checkingOutboundDrain = false;
        }
    }

    private ZLinkOneWaySubmitResult MapSendSubmitFailure(ZlinkSubmitException error) =>
        error.Result switch
        {
            ZlinkSubmitException.ErrorCode.Backpressured => new ZLinkOneWaySubmitResult(
                ZLinkOneWaySubmitStatus.Backpressured
            ),
            ZlinkSubmitException.ErrorCode.NotFound => new ZLinkOneWaySubmitResult(
                ZLinkOneWaySubmitStatus.RouteNotConnected
            ),
            ZlinkSubmitException.ErrorCode.NotConnected => new ZLinkOneWaySubmitResult(
                ZLinkOneWaySubmitStatus.RouteNotConnected
            ),
            ZlinkSubmitException.ErrorCode.Terminated => new ZLinkOneWaySubmitResult(
                ZLinkOneWaySubmitStatus.Shutdown
            ),
            _ => throw ZLinkRequestFailureMapper.CreateClientServerSubmitException(
                error,
                $"ClientServer send failed for '{_channelName}'"
            ),
        };

    private void TraceSentSend(string? sentPacketName)
    {
        if (sentPacketName is not null && _flow?.Enabled(ZLinkMessageFlowOutcome.Sent) == true)
            _flow.Trace(
                new ZLinkMessageFlowEvent(
                    ZLinkMessageFlowOutcome.Sent,
                    ZLinkDispatchErrorSurface.Channel,
                    ZLinkDispatchMessageKind.Send,
                    sentPacketName,
                    _channelName.Value
                )
            );
    }

    private enum RequestSubmitKind : byte
    {
        Immediate = 0,
        Backpressured = 1,
        Failed = 2,
        Canceled = 3,
    }

    private readonly struct RequestRecordSubmission
    {
        public RequestSubmitKind Kind { get; init; }
        public Task<IReadOnlyList<Message>>? ReplyTask { get; init; }
        public Task? Admitted { get; init; }
        public SubmissionCancellation? SubmissionCancellation { get; init; }
        public Exception? Error { get; init; }
        public CancellationToken CanceledToken { get; init; }
    }

    private RequestRecordSubmission TrySubmitRequestRecord(
        Message record,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        if (_stopToken.IsCancellationRequested)
        {
            record.Dispose();
            return new RequestRecordSubmission
            {
                Kind = RequestSubmitKind.Failed,
                Error = ZLinkRequestFailureMapper.CreateShutdownRequestException(
                    $"ClientServer channel '{_channelName}' is shutting down."
                ),
            };
        }
        if (cancellationToken.IsCancellationRequested)
        {
            record.Dispose();
            return new RequestRecordSubmission
            {
                Kind = RequestSubmitKind.Canceled,
                CanceledToken = cancellationToken,
            };
        }
        if (timeout <= TimeSpan.Zero)
        {
            record.Dispose();
            return new RequestRecordSubmission
            {
                Kind = RequestSubmitKind.Failed,
                Error = new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    $"ClientServer channel '{_channelName}' request timed out.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                ),
            };
        }
        if (!TryEnterSubmit())
        {
            record.Dispose();
            return new RequestRecordSubmission
            {
                Kind = RequestSubmitKind.Failed,
                Error = ZLinkRequestFailureMapper.CreateShutdownRequestException(
                    $"ClientServer channel '{_channelName}' is shutting down."
                ),
            };
        }

        // Counted before the submit: a request is never out while shutdown sees none waiting.
        BeginSentRequest();
        var sent = false;
        var handedOff = false;
        var submissionCancellation = SubmissionCancellation.ForSubmission(cancellationToken);
        RequestSubmission submission;
        try
        {
            if (
                _flow?.Enabled(ZLinkMessageFlowOutcome.Sent) == true
                && TryReadRecordHeader(record) is { } sentHeader
            )
                _flow.Trace(
                    new ZLinkMessageFlowEvent(
                        ZLinkMessageFlowOutcome.Sent,
                        ZLinkDispatchErrorSurface.Channel,
                        ZLinkDispatchMessageKind.Request,
                        sentHeader.MessageName,
                        _channelName.Value,
                        CorrelationId: sentHeader.CorrelationId
                    )
                );

            submission = _dealer
                .Request()
                .Message(record)
                .Timeout(timeout)
                .Async(submissionCancellation.Token);
            sent = submission.Result == SubmitResult.Ok;
            handedOff = true;
        }
        catch (ZlinkSubmitException error)
        {
            return new RequestRecordSubmission
            {
                Kind = RequestSubmitKind.Failed,
                Error = ZLinkRequestFailureMapper.CreateClientServerSubmitException(
                    error,
                    $"ClientServer request failed for '{_channelName}': {error.Result}."
                ),
            };
        }
        catch (ObjectDisposedException)
        {
            return new RequestRecordSubmission
            {
                Kind = RequestSubmitKind.Failed,
                Error = ZLinkRequestFailureMapper.CreateShutdownRequestException(
                    $"ClientServer channel '{_channelName}' is shutting down."
                ),
            };
        }
        finally
        {
            if (!sent)
                EndSentRequest();
            ExitSubmit();
            record.Dispose();
            if (!handedOff)
                submissionCancellation.Dispose();
        }

        if (sent)
        {
            return new RequestRecordSubmission
            {
                Kind = RequestSubmitKind.Immediate,
                ReplyTask = submission.Reply,
                SubmissionCancellation = submissionCancellation,
            };
        }

        return new RequestRecordSubmission
        {
            Kind = RequestSubmitKind.Backpressured,
            Admitted = submission.Admitted,
            ReplyTask = submission.Reply,
            SubmissionCancellation = submissionCancellation,
        };
    }

    private void CompleteImmediateRequest(
        Task<IReadOnlyList<Message>> replyTask,
        SubmissionCancellation submissionCancellation
    )
    {
        EndSentRequest();
        // CompletionOwner.Finish unregisters the binding token callback before settling
        // replyTask, so a successfully completed immediate reply can recycle its entry safely.
        if (replyTask.IsCompletedSuccessfully)
            submissionCancellation.Complete();
        else
            submissionCancellation.Dispose();
    }

    private Exception MapImmediateReplyException(
        Exception error,
        CancellationToken cancellationToken
    ) =>
        error switch
        {
            ZlinkRequestException requestError =>
                ZLinkRequestFailureMapper.CreateChannelCompletionException(
                    (RequestResult)(int)requestError.Result,
                    $"ClientServer channel '{_channelName}' request"
                ),
            ZlinkSubmitException submitError =>
                ZLinkRequestFailureMapper.CreateClientServerSubmitException(
                    submitError,
                    $"ClientServer channel '{_channelName}' request"
                ),
            ObjectDisposedException => ZLinkRequestFailureMapper.CreateShutdownRequestException(
                $"ClientServer channel '{_channelName}' request was interrupted by runtime shutdown."
            ),
            OperationCanceledException
                when _stopToken.IsCancellationRequested
                    && !cancellationToken.IsCancellationRequested =>
                ZLinkRequestFailureMapper.CreateShutdownRequestException(
                    $"ClientServer channel '{_channelName}' request was interrupted by runtime shutdown."
                ),
            _ => error,
        };

    internal static ZLinkRequest<TReply> CreateFailedRequest<TReply>(Exception failure)
    {
        if (failure is OperationCanceledException canceled)
        {
            var failedAdmitted = Task.FromException(failure);
            _ = failedAdmitted.Exception;
            var token = canceled.CancellationToken.IsCancellationRequested
                ? canceled.CancellationToken
                : new CancellationToken(true);
            return new ZLinkRequest<TReply>(
                new ValueTask(failedAdmitted),
                ValueTask.FromCanceled<TReply>(token)
            );
        }
        var failed = Task.FromException<TReply>(failure);
        _ = failed.Exception;
        return new ZLinkRequest<TReply>(new ValueTask(failed), new ValueTask<TReply>(failed));
    }

    internal interface IReplyDecoder<TReply>
    {
        TReply Decode(IReadOnlyList<Message> replyParts);
    }

    internal ZLinkRequest<TReply> RequestRecord<TDecoder, TReply>(
        Message record,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        CancellationToken outboundDrainingToken,
        TDecoder decoder,
        ZLinkChannelRequestTerminalTrace? terminal = null
    )
        where TDecoder : struct, IReplyDecoder<TReply>
    {
        var submission = TrySubmitRequestRecord(record, timeout, cancellationToken);
        switch (submission.Kind)
        {
            case RequestSubmitKind.Immediate:
                return new ZLinkRequest<TReply>(
                    ValueTask.CompletedTask,
                    AwaitImmediateDecodedReplyAsync<TDecoder, TReply>(
                        submission.ReplyTask!,
                        cancellationToken,
                        submission.SubmissionCancellation!,
                        decoder,
                        terminal
                    )
                );
            case RequestSubmitKind.Backpressured:
                return StartBackpressuredRequest<TDecoder, TReply>(
                    submission.Admitted!,
                    submission.ReplyTask!,
                    timeout,
                    cancellationToken,
                    outboundDrainingToken,
                    submission.SubmissionCancellation!,
                    decoder,
                    terminal
                );
            case RequestSubmitKind.Canceled:
            {
                var canceled = new OperationCanceledException(submission.CanceledToken);
                terminal?.Failed(canceled);
                terminal?.Dispose();
                return CreateFailedRequest<TReply>(canceled);
            }
            default:
            {
                var error = submission.Error!;
                terminal?.Failed(error);
                terminal?.Dispose();
                return CreateFailedRequest<TReply>(error);
            }
        }
    }

    private async ValueTask<TReply> AwaitImmediateDecodedReplyAsync<TDecoder, TReply>(
        Task<IReadOnlyList<Message>> replyTask,
        CancellationToken cancellationToken,
        SubmissionCancellation submissionCancellation,
        TDecoder decoder,
        ZLinkChannelRequestTerminalTrace? terminal
    )
        where TDecoder : struct, IReplyDecoder<TReply>
    {
        try
        {
            IReadOnlyList<Message> replyParts;
            try
            {
                replyParts = await replyTask.ConfigureAwait(false);
            }
            catch (Exception error)
            {
                var mapped = MapImmediateReplyException(error, cancellationToken);
                if (ReferenceEquals(mapped, error))
                    throw;
                throw mapped;
            }
            finally
            {
                CompleteImmediateRequest(replyTask, submissionCancellation);
            }
            var decoded = decoder.Decode(replyParts);
            terminal?.Succeeded();
            return decoded;
        }
        catch (Exception failure)
        {
            terminal?.Failed(failure);
            throw;
        }
        finally
        {
            terminal?.Dispose();
        }
    }

    internal ValueTask<IReadOnlyList<Message>> RequestRecordAsync(
        Message record,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null,
        CancellationToken outboundDrainingToken = default
    )
    {
        var submission = TrySubmitRequestRecord(record, timeout, cancellationToken);
        return submission.Kind switch
        {
            // Spec 01 §10.1: immediately accepted requests register nothing in the Framework
            // deadline index; Core owns the request timeout and completion.
            RequestSubmitKind.Immediate => CompleteAndAwaitImmediate(
                submission.ReplyTask!,
                cancellationToken,
                requestAdmission,
                submission.SubmissionCancellation!
            ),
            RequestSubmitKind.Backpressured => AwaitBackpressuredReplyAsync(
                submission.Admitted!,
                submission.ReplyTask!,
                timeout,
                cancellationToken,
                requestAdmission,
                outboundDrainingToken,
                submission.SubmissionCancellation!
            ),
            RequestSubmitKind.Canceled => ValueTask.FromCanceled<IReadOnlyList<Message>>(
                submission.CanceledToken
            ),
            _ => ValueTask.FromException<IReadOnlyList<Message>>(submission.Error!),
        };

        ValueTask<IReadOnlyList<Message>> CompleteAndAwaitImmediate(
            Task<IReadOnlyList<Message>> replyTask,
            CancellationToken token,
            ZLinkRequestAdmission? admission,
            SubmissionCancellation cancellation
        )
        {
            admission?.Complete();
            return AwaitImmediateReplyAsync(replyTask, token, cancellation);
        }
    }

    private async ValueTask<IReadOnlyList<Message>> AwaitImmediateReplyAsync(
        Task<IReadOnlyList<Message>> replyTask,
        CancellationToken cancellationToken,
        SubmissionCancellation submissionCancellation
    )
    {
        try
        {
            return await replyTask.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            var mapped = MapImmediateReplyException(error, cancellationToken);
            if (ReferenceEquals(mapped, error))
                throw;
            throw mapped;
        }
        finally
        {
            CompleteImmediateRequest(replyTask, submissionCancellation);
        }
    }

    private static ExecutionContext? s_defaultExecutionContext;

    private static ExecutionContext? CaptureNonDefaultExecutionContext()
    {
        var current = ExecutionContext.Capture();
        if (current is null)
            return null;
        var def = Volatile.Read(ref s_defaultExecutionContext);
        if (def is not null && ReferenceEquals(current, def))
            return null;
        if (def is null)
        {
            ThreadPool.UnsafeQueueUserWorkItem<object?>(
                static _ =>
                {
                    if (Volatile.Read(ref s_defaultExecutionContext) is null)
                        Volatile.Write(ref s_defaultExecutionContext, ExecutionContext.Capture());
                },
                null,
                preferLocal: false
            );
        }
        return current;
    }

    private readonly struct IdentityReplyDecoder : IReplyDecoder<IReadOnlyList<Message>>
    {
        public IReadOnlyList<Message> Decode(IReadOnlyList<Message> replyParts) => replyParts;
    }

    internal ZLinkRequest<TReply> StartBackpressuredRequest<TDecoder, TReply>(
        Task admitted,
        Task<IReadOnlyList<Message>> replyTask,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        CancellationToken outboundDrainingToken,
        SubmissionCancellation submissionCancellation,
        TDecoder decoder,
        ZLinkChannelRequestTerminalTrace? terminal = null
    )
        where TDecoder : struct, IReplyDecoder<TReply>
    {
        var operation = new BackpressuredRequestOperation<TDecoder, TReply>(
            this,
            admitted,
            replyTask,
            timeout,
            cancellationToken,
            outboundDrainingToken,
            submissionCancellation,
            decoder,
            terminal,
            exposeAdmittedTask: true,
            externalAdmission: null
        );
        operation.Start();
        return new ZLinkRequest<TReply>(
            new ValueTask(operation.AdmittedTask!),
            new ValueTask<TReply>(operation.Task)
        );
    }

    internal ValueTask<IReadOnlyList<Message>> AwaitBackpressuredReplyAsync(
        Task admitted,
        Task<IReadOnlyList<Message>> replyTask,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission,
        CancellationToken outboundDrainingToken,
        SubmissionCancellation submissionCancellation
    )
    {
        var operation = new BackpressuredRequestOperation<
            IdentityReplyDecoder,
            IReadOnlyList<Message>
        >(
            this,
            admitted,
            replyTask,
            timeout,
            cancellationToken,
            outboundDrainingToken,
            submissionCancellation,
            default,
            terminal: null,
            exposeAdmittedTask: false,
            externalAdmission: requestAdmission
        );
        operation.Start();
        return new ValueTask<IReadOnlyList<Message>>(operation.Task);
    }

    private interface IBackpressuredDeadlineTarget
    {
        bool IsPending { get; }
        void Fail(Exception error);
    }

    private sealed class BackpressuredDeadlineSlot : ZLinkRequestDeadlineIndex.IDeadlineEntry
    {
        private readonly long _deadline;
        private IBackpressuredDeadlineTarget? _target;

        internal BackpressuredDeadlineSlot(long deadline, IBackpressuredDeadlineTarget target)
        {
            _deadline = deadline;
            _target = target;
        }

        public long Deadline => _deadline;
        long IZLinkDeadlineEntry<ZLinkRequestDeadlineIndex.IDeadlineEntry>.AbsoluteDeadline =>
            _deadline;
        public ZLinkRequestDeadlineIndex.IDeadlineEntry? DeadlineNext { get; set; }
        public ZLinkRequestDeadlineIndex.IDeadlineEntry? DeadlinePrevious { get; set; }

        public bool IsPending
        {
            get
            {
                var target = Volatile.Read(ref _target);
                return target is not null && target.IsPending;
            }
        }

        public void PublishTerminalAuthority() { }

        public void Fail(Exception error)
        {
            var target = Volatile.Read(ref _target);
            target?.Fail(error);
        }

        internal void Detach() => Volatile.Write(ref _target, null);
    }

    private sealed class BackpressuredRequestOperation<TDecoder, TReply>
        : TaskCompletionSource<TReply>,
            IBackpressuredDeadlineTarget,
            IBackpressuredRequestNode,
            IThreadPoolWorkItem
        where TDecoder : struct, IReplyDecoder<TReply>
    {
        private const int StatePending = 0;
        private const int StateAdmitted = 1;
        private const int StateTerminal = 2;

        private readonly ZLinkClientServerClientRuntime _runtime;
        private readonly Task _admittedTask;
        private readonly Task<IReadOnlyList<Message>> _replyTask;
        private readonly CancellationToken _cancellationToken;
        private readonly CancellationToken _outboundDrainingToken;
        private readonly SubmissionCancellation _submissionCancellation;
        private readonly ZLinkRequestAdmission? _externalAdmission;
        private readonly TaskCompletionSource? _admittedSource;
        private readonly TDecoder _decoder;
        private readonly ZLinkChannelRequestTerminalTrace? _terminal;
        private readonly ExecutionContext? _callerContext;
        private readonly BackpressuredDeadlineSlot _deadlineSlot;

        private CancellationTokenRegistration _cancelRegistration;
        private int _state;
        private int _drainTracked;
        private int _replyObserved;
        private bool _observingReply;
        private bool _cancelDisposed;
        private ValueTask<bool> _deadlineRegistration;
        private Action? _continuation;
        private IReadOnlyList<Message>? _pendingReplyParts;
        private TReply? _decodedReply;
        private Exception? _decodeFailure;
        private Exception? _pendingTerminalFailure;

        public IBackpressuredRequestNode? ActivePrev { get; set; }
        public IBackpressuredRequestNode? ActiveNext { get; set; }
        public bool InActiveList { get; set; }

        public bool IsPending => Volatile.Read(ref _state) != StateTerminal;

        internal Task? AdmittedTask => _admittedSource?.Task;

        internal BackpressuredRequestOperation(
            ZLinkClientServerClientRuntime runtime,
            Task admittedTask,
            Task<IReadOnlyList<Message>> replyTask,
            TimeSpan timeout,
            CancellationToken cancellationToken,
            CancellationToken outboundDrainingToken,
            SubmissionCancellation submissionCancellation,
            TDecoder decoder,
            ZLinkChannelRequestTerminalTrace? terminal,
            bool exposeAdmittedTask,
            ZLinkRequestAdmission? externalAdmission
        )
            : base(TaskCreationOptions.RunContinuationsAsynchronously)
        {
            _runtime = runtime;
            _admittedTask = admittedTask;
            _replyTask = replyTask;
            _cancellationToken = cancellationToken;
            _outboundDrainingToken = outboundDrainingToken;
            _submissionCancellation = submissionCancellation;
            _decoder = decoder;
            _terminal = terminal;
            _externalAdmission = externalAdmission;
            _admittedSource = exposeAdmittedTask
                ? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
                : null;
            _callerContext = CaptureNonDefaultExecutionContext();
            _deadlineSlot = new BackpressuredDeadlineSlot(
                runtime._requestDeadlines.ComputeDeadline(timeout),
                this
            );
        }

        public void FailForShutdown() =>
            Fail(
                ZLinkRequestFailureMapper.CreateShutdownRequestException(
                    $"ClientServer channel '{_runtime._channelName}' request was interrupted by runtime shutdown."
                )
            );

        internal void Start()
        {
            _submissionCancellation.MarkBackpressured();

            var trackDrain = !_admittedTask.IsCompleted;
            if (trackDrain)
                Volatile.Write(ref _drainTracked, 1);

            // Register in the runtime stop list, check stopped state, and track drain under one lock.
            if (
                !_runtime.TryRegisterActiveBackpressuredRequest(
                    this,
                    trackDrain ? _submissionCancellation : null,
                    trackDrain ? _admittedTask : null,
                    _outboundDrainingToken
                )
            )
            {
                FailForShutdown();
                return;
            }

            if (_cancellationToken.CanBeCanceled)
            {
                var registration = _cancellationToken.UnsafeRegister(
                    static (state, token) =>
                        ((BackpressuredRequestOperation<TDecoder, TReply>)state!).OnCallerCanceled(
                            token
                        ),
                    this
                );
                _runtime.BeforeCancelRegistrationStoreForTest?.Invoke();
                var shouldUnregister = false;
                lock (this)
                {
                    if (_cancelDisposed)
                        shouldUnregister = true;
                    else
                        _cancelRegistration = registration;
                }
                if (shouldUnregister)
                {
                    if (registration.Unregister())
                        _runtime.OnCancelRegistrationUnregisteredForTest?.Invoke();
                    return;
                }
            }

            if (!IsPending)
                return;

            try
            {
                _deadlineRegistration = _runtime._requestDeadlines.RegisterExternalAsync(
                    _deadlineSlot
                );
            }
            catch (ObjectDisposedException)
            {
                Fail(
                    ZLinkRequestFailureMapper.CreateShutdownRequestException(
                        $"ClientServer channel '{_runtime._channelName}' is shutting down."
                    )
                );
                return;
            }
            catch (Exception error)
            {
                Fail(error);
                return;
            }
            if (_deadlineRegistration.IsCompleted)
            {
                if (!HandleDeadlineRegistrationCompleted())
                    return;
            }
            else
            {
                _deadlineRegistration
                    .GetAwaiter()
                    .UnsafeOnCompleted(OnDeadlineRegistrationCompleted);
            }

            if (_admittedTask.IsCompleted)
                OnAdmittedCompleted();
            else
                _admittedTask.GetAwaiter().UnsafeOnCompleted(GetContinuation());
        }

        private void OnDeadlineRegistrationCompleted() => HandleDeadlineRegistrationCompleted();

        private bool HandleDeadlineRegistrationCompleted()
        {
            try
            {
                if (_deadlineRegistration.GetAwaiter().GetResult())
                    return true;
                Fail(
                    ZLinkRequestFailureMapper.CreateShutdownRequestException(
                        $"ClientServer channel '{_runtime._channelName}' is shutting down."
                    )
                );
                return false;
            }
            catch (ObjectDisposedException)
            {
                Fail(
                    ZLinkRequestFailureMapper.CreateShutdownRequestException(
                        $"ClientServer channel '{_runtime._channelName}' is shutting down."
                    )
                );
                return false;
            }
            catch (Exception error)
            {
                Fail(error);
                return false;
            }
        }

        private void OnCallerCanceled(CancellationToken token)
        {
            _submissionCancellation.CancelForCaller();
            Fail(new OperationCanceledException(token));
        }

        private Action GetContinuation() => _continuation ??= OnContinuation;

        private void OnContinuation()
        {
            if (Volatile.Read(ref _observingReply))
                OnReplyCompleted();
            else
                OnAdmittedCompleted();
        }

        private void OnAdmittedCompleted()
        {
            if (Volatile.Read(ref _drainTracked) != 0)
            {
                var removed = _runtime.TryRemoveBackpressuredSubmission(_submissionCancellation);
                if (removed)
                    Volatile.Write(ref _drainTracked, 0);
                else if (_submissionCancellation.DrainCancellationStarted)
                {
                    var drainCompletion = _submissionCancellation.DrainCancellation;
                    if (!drainCompletion.IsCompleted)
                    {
                        drainCompletion.GetAwaiter().UnsafeOnCompleted(ResolveAfterDrainCheck);
                        return;
                    }
                }
            }

            ResolveAfterDrainCheck();
        }

        private void ResolveAfterDrainCheck()
        {
            if (
                _submissionCancellation.DrainCancellationIssued
                && _admittedTask.IsCanceled
                && !_cancellationToken.IsCancellationRequested
            )
            {
                Fail(
                    ZLinkRequestFailureMapper.CreateShutdownRequestException(
                        $"ClientServer channel '{_runtime._channelName}' request was interrupted by host drain."
                    )
                );
                return;
            }

            if (!IsPending)
            {
                EnsureReplyAbandoned();
                return;
            }

            if (_admittedTask.IsCompletedSuccessfully)
            {
                // Count before publishing admission so shutdown never sees 0 in-flight requests
                // while an admitted request is out, and EndSentRequest never precedes BeginSentRequest.
                _runtime.BeginSentRequest();
                if (
                    Interlocked.CompareExchange(ref _state, StateAdmitted, StatePending)
                    == StatePending
                )
                {
                    _admittedSource?.TrySetResult();
                    _externalAdmission?.Complete();
                }
                else
                {
                    _runtime.EndSentRequest();
                    EnsureReplyAbandoned();
                    return;
                }
            }

            ObserveReplyTask();
        }

        private void ObserveReplyTask()
        {
            if (Interlocked.Exchange(ref _replyObserved, 1) != 0)
                return;
            if (_replyTask.IsCompleted)
            {
                OnReplyCompleted();
            }
            else
            {
                Volatile.Write(ref _observingReply, true);
                _replyTask.GetAwaiter().UnsafeOnCompleted(GetContinuation());
            }
        }

        private void EnsureReplyAbandoned()
        {
            if (Interlocked.Exchange(ref _replyObserved, 1) != 0)
                return;
            if (_replyTask.IsCompleted)
            {
                if (_replyTask.IsCompletedSuccessfully)
                    ZLinkMessageParts.DisposeAll(_replyTask.Result);
                else if (_replyTask.IsFaulted)
                    _ = _replyTask.Exception;
            }
            else
            {
                ObserveAbandonedReply(_replyTask);
            }
        }

        private void OnReplyCompleted()
        {
            if (_replyTask.IsCompletedSuccessfully)
            {
                var replyParts = _replyTask.Result;
                var previous = Interlocked.Exchange(ref _state, StateTerminal);
                if (previous == StateTerminal)
                {
                    ZLinkMessageParts.DisposeAll(replyParts);
                    return;
                }

                CleanupOnTerminal(wasAdmitted: previous == StateAdmitted);
                if (previous == StatePending)
                {
                    _admittedSource?.TrySetResult();
                    _externalAdmission?.Complete();
                }

                _pendingReplyParts = replyParts;
                ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
                return;
            }

            Exception rawError;
            if (_replyTask.IsCanceled)
            {
                try
                {
                    _replyTask.GetAwaiter().GetResult();
                    return;
                }
                catch (OperationCanceledException canceled)
                {
                    rawError = canceled;
                }
            }
            else
            {
                rawError = _replyTask.Exception!.InnerException!;
            }

            Fail(MapReplyException(rawError));
        }

        private void DecodeInCallerContext()
        {
            var replyParts = _pendingReplyParts!;
            _pendingReplyParts = null;
            try
            {
                _decodedReply = _decoder.Decode(replyParts);
                _terminal?.Succeeded();
                _terminal?.Dispose();
            }
            catch (Exception failure)
            {
                _decodedReply = default;
                _decodeFailure = failure;
                _terminal?.Failed(failure);
                _terminal?.Dispose();
            }
        }

        private Exception MapReplyException(Exception error) =>
            error switch
            {
                ZlinkRequestException requestError =>
                    ZLinkRequestFailureMapper.CreateChannelCompletionException(
                        (RequestResult)(int)requestError.Result,
                        $"ClientServer channel '{_runtime._channelName}' request"
                    ),
                ZlinkSubmitException submitError =>
                    ZLinkRequestFailureMapper.CreateClientServerSubmitException(
                        submitError,
                        $"ClientServer channel '{_runtime._channelName}' request"
                    ),
                ObjectDisposedException =>
                    ZLinkRequestFailureMapper.CreateShutdownRequestException(
                        $"ClientServer channel '{_runtime._channelName}' request was interrupted by runtime shutdown."
                    ),
                OperationCanceledException canceled =>
                    !_cancellationToken.IsCancellationRequested
                    && (
                        _runtime._stopToken.IsCancellationRequested
                        || _submissionCancellation.DrainCancellationIssued
                    )
                        ? ZLinkRequestFailureMapper.CreateShutdownRequestException(
                            $"ClientServer channel '{_runtime._channelName}' request was interrupted by runtime shutdown."
                        )
                        : canceled,
                _ => error,
            };

        private Exception MapFailureException(Exception error) =>
            error is ZlinkRequestException { Result: ZlinkRequestException.ErrorCode.TimedOut }
                ? new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    $"ClientServer channel '{_runtime._channelName}' request timed out.",
                    ZLinkRetryAdvice.RetryAfterBackoff,
                    error
                )
                : error;

        public void Fail(Exception error)
        {
            var previous = Interlocked.Exchange(ref _state, StateTerminal);
            if (previous == StateTerminal)
                return;

            var mapped = MapFailureException(error);
            CleanupOnTerminal(wasAdmitted: previous == StateAdmitted);
            EnsureReplyAbandoned();

            if (previous == StatePending)
            {
                if (_admittedSource is not null && _admittedSource.TrySetException(mapped))
                    _ = _admittedSource.Task.Exception;
                _externalAdmission?.TryFail(mapped);
            }

            _pendingTerminalFailure = mapped;
            ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
        }

        private void RunDecodeInCallerContext()
        {
            if (_callerContext is not null)
            {
                ExecutionContext.Run(
                    _callerContext,
                    static state =>
                        ((BackpressuredRequestOperation<TDecoder, TReply>)state!)
                            .DecodeInCallerContext(),
                    this
                );
            }
            else
            {
                DecodeInCallerContext();
            }

            if (_decodeFailure is { } failure)
            {
                _decodeFailure = null;
                SetFailedReply(failure);
            }
            else
            {
                var decoded = _decodedReply!;
                _decodedReply = default;
                TrySetResult(decoded);
            }
        }

        void IThreadPoolWorkItem.Execute()
        {
            if (_pendingReplyParts is not null)
            {
                RunDecodeInCallerContext();
                return;
            }

            if (_pendingTerminalFailure is not null)
            {
                var mapped = _pendingTerminalFailure;
                if (_terminal is not null)
                {
                    if (_callerContext is not null)
                    {
                        ExecutionContext.Run(
                            _callerContext,
                            static state =>
                                ((BackpressuredRequestOperation<TDecoder, TReply>)state!)
                                    .EmitTerminalFailure(),
                            this
                        );
                    }
                    else
                    {
                        EmitTerminalFailure();
                    }
                }
                else
                {
                    _pendingTerminalFailure = null;
                }
                SetFailedReply(mapped);
            }
        }

        private void EmitTerminalFailure()
        {
            var mapped = _pendingTerminalFailure!;
            _pendingTerminalFailure = null;
            _terminal?.Failed(mapped);
            _terminal?.Dispose();
        }

        private void SetFailedReply(Exception mapped)
        {
            if (mapped is OperationCanceledException canceled)
            {
                TrySetCanceled(canceled.CancellationToken);
            }
            else if (TrySetException(mapped))
            {
                _ = Task.Exception;
            }
        }

        private void CleanupOnTerminal(bool wasAdmitted)
        {
            _deadlineSlot.Detach();
            if (_cancellationToken.CanBeCanceled)
            {
                CancellationTokenRegistration registration;
                lock (this)
                {
                    _cancelDisposed = true;
                    registration = _cancelRegistration;
                    _cancelRegistration = default;
                }
                if (registration.Unregister())
                    _runtime.OnCancelRegistrationUnregisteredForTest?.Invoke();
            }
            _runtime.UnregisterActiveBackpressuredRequest(
                this,
                Volatile.Read(ref _drainTracked) != 0 ? _submissionCancellation : null
            );
            if (wasAdmitted)
                _runtime.EndSentRequest();
            else if (!_admittedTask.IsCompleted)
                _submissionCancellation.CancelForCaller();
            _submissionCancellation.Dispose();
        }
    }

    private static void ObserveAbandonedReply(Task<IReadOnlyList<Message>> replyTask)
    {
        _ = replyTask.ContinueWith(
            static completed =>
            {
                if (completed.IsCompletedSuccessfully)
                    ZLinkMessageParts.DisposeAll(completed.Result);
                else
                    _ = completed.Exception;
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
    }

    internal IReadOnlyList<ZLinkClientServerConnectionSnapshot> SnapshotConnections() =>
        RunState(SnapshotConnectionsOnLane);

    internal int ReadyCount =>
        RunState(() => SnapshotConnectionsOnLane().Count(static value => value.Ready));

    internal IAsyncDisposable GetMonitoringSocket() => _dealer;

    internal int ConnectedEndpointCount => RunState(() => _connectedEndpoints.Count);

    internal long DeadlineRegistrationCount => _requestDeadlines.RegistrationCount;

    internal int ActiveDeadlineCount => _requestDeadlines.PendingCount;

    internal Action? BeforeCancelRegistrationStoreForTest { get; set; }

    internal Action? OnCancelRegistrationUnregisteredForTest { get; set; }

    internal ValueTask CloseStateLaneForTestAsync() => _lane.DisposeAsync();

    public ValueTask DisposeAsync() =>
        new(ZLinkRuntimeTaskRunner.RunDisposal(ref _disposeTask, DisposeCoreAsync));

    private async Task DisposeCoreAsync()
    {
        var failures = new ZLinkFailureCollector();
        IDisposable? attachment = null;
        await failures
            .CaptureAsync(async () =>
            {
                attachment = await _lane
                    .RunAsync(() =>
                    {
                        var current = _manualConnectionAttachment;
                        _manualConnectionAttachment = null;
                        return current;
                    })
                    .ConfigureAwait(false);
            })
            .ConfigureAwait(false);
        failures.Capture(() => attachment?.Dispose());
        await failures.CaptureAsync(CloseSubmitGateAsync).ConfigureAwait(false);
        await failures
            .CaptureAsync(() =>
                _lane.RunAsync(() =>
                {
                    _disposing = true;
                })
            )
            .ConfigureAwait(false);
        await failures
            .CaptureAsync(async () =>
            {
                if (Volatile.Read(ref _receiveStopDisposed) == 0)
                    await _receiveStop.CancelAsync().ConfigureAwait(false);
            })
            .ConfigureAwait(false);
        failures.Capture(DisposeOutboundDrainTracking);
        await failures.CaptureAsync(_receiveOwner.CloseAsync).ConfigureAwait(false);
        await failures.CaptureAsync(_requestDeadlines.DisposeAsync).ConfigureAwait(false);
        failures.ThrowIfAny();
        if (Interlocked.Exchange(ref _receiveStopDisposed, 1) == 0)
            _receiveStop.Dispose();
    }

    private async ValueTask CloseResourcesAsync()
    {
        var failures = new ZLinkFailureCollector();
        if (Interlocked.Exchange(ref _monitorDisposed, 1) == 0)
            await failures.CaptureAsync(_monitor.DisposeAsync).ConfigureAwait(false);
        await failures.CaptureAsync(_dealer.DisposeAsync).ConfigureAwait(false);
        failures.ThrowIfAny();
    }

    private async ValueTask RunReceiveLoopAsync(CancellationToken cancellationToken)
    {
        await using var source = _receiveSource;

        var events = new ZLinkProcessExecutionPool.ReceiveEvent[2];
        var monitorBatch = new List<MonitorEvent>();
        using var unsolicitedStorage = Received.Create();
        var consecutiveErrors = 0;

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                source.SetCancellationToken(cancellationToken);
                var count = await source
                    .WaitAsync(events, Timeout.InfiniteTimeSpan)
                    .ConfigureAwait(false);

                var dealerReadable = false;
                var connectChanged = false;
                var monitorReadable = false;
                for (var index = 0; index < count; index++)
                {
                    var item = events[index];
                    if (item.Slot == DealerSlot)
                    {
                        if ((item.Revents & PollEventFlags.PollIn) != 0)
                            dealerReadable = true;
                        if ((item.Revents & PollEventFlags.PollConnect) != 0)
                            connectChanged = true;
                    }
                    else if (
                        item.Slot == MonitorSlot
                        && (item.Revents & PollEventFlags.PollIn) != 0
                    )
                    {
                        monitorReadable = true;
                    }
                }

                if (monitorReadable)
                {
                    monitorBatch.Clear();
                    while (_monitor.Recv(RecvFlags.DontWait) is { } evt)
                        monitorBatch.Add(evt);
                }

                IReadOnlyList<ConnectionAttempt>? attemptsSnapshot = null;
                if (connectChanged || (monitorReadable && monitorBatch.Count > 0))
                    attemptsSnapshot = _dealer.ConnectionAttemptsSnapshot();

                if (monitorBatch.Count > 0 || attemptsSnapshot is not null)
                {
                    bool stateChanged;
                    try
                    {
                        stateChanged = await _lane
                            .RunAsync(() =>
                            {
                                var updated = false;
                                if (monitorBatch.Count > 0)
                                    updated |= ApplyMonitorEventsOnLane(monitorBatch);
                                if (attemptsSnapshot is not null)
                                    updated |= ApplyAttemptsSnapshotOnLane(attemptsSnapshot);
                                return updated;
                            })
                            .ConfigureAwait(false);
                    }
                    finally
                    {
                        monitorBatch.Clear();
                        await source.ResumeAsync().ConfigureAwait(false);
                    }
                    if (stateChanged)
                        NotifyStateChanged();
                }

                if (dealerReadable)
                    DrainUnsolicitedDealerData(unsolicitedStorage);

                consecutiveErrors = 0;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (ObjectDisposedException)
            {
                break;
            }
            catch (Exception exception)
            {
                _errorSink.ReportRuntimeTaskException(
                    $"client-server-client:{_channelName}",
                    exception
                );
                consecutiveErrors++;
                var backoffMs = Math.Min(200, 10 << Math.Min(consecutiveErrors - 1, 4));
                try
                {
                    await Task.Delay(backoffMs, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
            }
        }
    }

    // Spec 02-channel-messaging §8: any unsolicited non-reply DATA on a Client DEALER
    // is a ProtocolError; log/record every message and keep the connection open.
    // Bound per-poll drain so a flooding peer cannot starve completions
    // or monitor processing on the receive loop.
    private void DrainUnsolicitedDealerData(Received storage)
    {
        for (var drained = 0; drained < MaxUnsolicitedDrainPerPoll; drained++)
        {
            bool received;
            try
            {
                received = _dealer.Recv(storage, RecvFlags.DontWait);
            }
            catch (ObjectDisposedException)
            {
                return;
            }
            catch (ZlinkRecvException)
            {
                return;
            }
            if (!received)
                return;

            _logger?.LogError(
                "ClientServer client '{ChannelName}' received unsolicited non-reply data (ProtocolError).",
                _channelName.Value
            );
            if (_dispatchErrors is { Enabled: true })
            {
                _dispatchErrors.Report(
                    new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.Channel,
                        ZLinkDispatchMessageKind.Send,
                        ZLinkDispatchErrorReason.UnexpectedReply,
                        ZLinkDispatchErrorAction.Drop,
                        string.Empty,
                        _channelName.Value
                    )
                );
            }
            storage.Dispose();
        }
    }

    private bool ReconcileEndpointsOnLane(
        string? manualEndpointToPropagate,
        string? removedManualEndpoint = null,
        IReadOnlySet<string>? removedAutomaticEndpoints = null
    )
    {
        var desired = new HashSet<string>(StringComparer.Ordinal);
        string? mergedManual = null;
        var local = _localServer;
        foreach (var manual in _manualEndpoints)
        {
            if (
                local is { } localInfo
                && IsSameProcessLoopbackMatch(manual, localInfo.BoundEndpoint)
            )
            {
                // Spec 03-client-server-channel §3.1: multiple manual endpoints for the
                // same-process Server share one connection using the first-registered
                // manual endpoint until that endpoint is removed.
                if (mergedManual is null)
                {
                    mergedManual = manual;
                    desired.Add(manual);
                }
                continue;
            }
            desired.Add(manual);
        }

        if (local is { } defaultLocal && mergedManual is null && defaultLocal.ConnectByDefault)
            desired.Add(defaultLocal.AdvertisedEndpoint);
        _mergedLocalManualEndpoint = mergedManual;

        foreach (var (endpoint, descriptor) in _automaticByEndpoint)
        {
            if (
                mergedManual is not null
                && _localServer is { } localServer
                && descriptor.ServerRid == localServer.ServerRid
                && descriptor.LifecycleGeneration == localServer.LifecycleGeneration
            )
                continue;
            desired.Add(endpoint);
        }

        var changed = false;
        var toDisconnect = _connectedEndpoints.Where(ep => !desired.Contains(ep)).ToArray();
        foreach (var ep in toDisconnect)
        {
            if (
                !StringComparer.Ordinal.Equals(ep, removedManualEndpoint)
                && _monitorByEndpoint.TryGetValue(ep, out var peer)
                && peer.Weight == 0
            )
            {
                if (removedAutomaticEndpoints?.Contains(ep) == true)
                    peer.RetainAfterAutomaticRemoval = true;
                if (
                    peer.RetainAfterAutomaticRemoval
                    && !(
                        mergedManual is not null
                        && local is { } localInfo
                        && IsSameProcessLoopbackMatch(ep, localInfo.BoundEndpoint)
                    )
                )
                    continue;
            }
            try
            {
                _dealer.Disconnect(ep);
            }
            catch (Exception exception)
            {
                _errorSink.ReportRuntimeTaskException(
                    $"client-server-client-disconnect:{_channelName}",
                    exception
                );
            }
            _connectedEndpoints.Remove(ep);
            _attemptsByEndpoint.Remove(ep);
            _monitorByEndpoint.Remove(ep);
            changed = true;
        }

        foreach (var ep in desired)
        {
            if (_connectedEndpoints.Contains(ep))
                continue;

            var isManualPropagate =
                manualEndpointToPropagate is not null
                && StringComparer.Ordinal.Equals(ep, manualEndpointToPropagate);
            if (isManualPropagate)
            {
                _dealer.Connect(ep);
                _connectedEndpoints.Add(ep);
                changed = true;
                continue;
            }

            try
            {
                _dealer.Connect(ep);
                _connectedEndpoints.Add(ep);
                changed = true;
            }
            catch (Exception exception)
            {
                // Isolate a malformed automatic endpoint so remaining endpoints and
                // channels continue unaffected.
                _errorSink.ReportRuntimeTaskException(
                    $"client-server-client-connect:{_channelName}",
                    exception
                );
            }
        }

        if (changed)
        {
            try
            {
                _ = ApplyAttemptsSnapshotOnLane(_dealer.ConnectionAttemptsSnapshot());
            }
            catch (ObjectDisposedException) { }
        }
        return changed;
    }

    internal ValueTask<bool> ApplyMonitorEventsAsync(List<MonitorEvent> batch) =>
        _lane.RunAsync(() => ApplyMonitorEventsOnLane(batch));

    private bool ApplyMonitorEventsOnLane(List<MonitorEvent> batch) =>
        ApplyMonitorEvents(_connectedEndpoints, _monitorByEndpoint, batch);

    internal static bool ApplyMonitorEvents(
        IReadOnlySet<string> connectedEndpoints,
        Dictionary<string, EndpointMonitorState> monitorByEndpoint,
        IReadOnlyList<MonitorEvent> batch
    )
    {
        var changed = false;
        foreach (var evt in batch)
        {
            var endpoint = ResolveConnectedMonitorEndpoint(
                connectedEndpoints,
                ZLinkEndpointNotation.Normalize(evt.RemoteAddr)
            );
            if (endpoint is null)
                continue;

            if (
                evt.Event == MonitorEventType.ConnectionReady
                && (evt.Flags & MonitorEventFlags.ConnectionReadyEdge) != 0
            )
            {
                if (!monitorByEndpoint.TryGetValue(endpoint, out var state))
                {
                    state = new EndpointMonitorState();
                    monitorByEndpoint[endpoint] = state;
                }
                if (IsStaleConnectionId(state, evt.ConnectionId))
                    continue;
                if (state.ConnectionId != evt.ConnectionId)
                {
                    state.ConnectionId = evt.ConnectionId;
                    state.Weight = DefaultPeerWeight;
                    state.RetainAfterAutomaticRemoval = false;
                    changed = true;
                }
                if (evt.RoutingId is { Size: > 0 } rid && state.ServerRid != rid)
                {
                    state.ServerRid = rid;
                    changed = true;
                }
            }
            else if (evt.Event == MonitorEventType.PeerWeightChanged)
            {
                if (!monitorByEndpoint.TryGetValue(endpoint, out var state))
                {
                    state = new EndpointMonitorState();
                    monitorByEndpoint[endpoint] = state;
                }
                if (IsStaleConnectionId(state, evt.ConnectionId))
                    continue;
                var newWeight = (int)evt.Value;
                if (state.ConnectionId != evt.ConnectionId)
                {
                    state.ConnectionId = evt.ConnectionId;
                    state.RetainAfterAutomaticRemoval = false;
                    changed = true;
                }
                if (evt.RoutingId is { Size: > 0 } rid && state.ServerRid != rid)
                {
                    state.ServerRid = rid;
                    changed = true;
                }
                if (state.Weight != newWeight)
                {
                    state.Weight = newWeight;
                    changed = true;
                }
            }
            else if (evt.Event == MonitorEventType.Disconnected)
            {
                if (monitorByEndpoint.TryGetValue(endpoint, out var state))
                {
                    if (evt.ConnectionId != 0 && evt.ConnectionId > state.ClosedConnectionId)
                        state.ClosedConnectionId = evt.ConnectionId;
                    if (
                        evt.ConnectionId == 0
                        || state.ConnectionId == 0
                        || evt.ConnectionId >= state.ConnectionId
                    )
                    {
                        // Preserve the last known ServerRid while the endpoint remains
                        // configured so manual targets stay visible as NotConnected during
                        // reconnect (spec 01-runtime-monitoring §5).
                        state.ConnectionId = 0;
                        state.Weight = DefaultPeerWeight;
                        state.RetainAfterAutomaticRemoval = false;
                        changed = true;
                    }
                }
            }
        }
        return changed;
    }

    private static bool IsStaleConnectionId(EndpointMonitorState state, ulong connectionId)
    {
        if (connectionId == 0)
            return false;
        if (state.ConnectionId != 0 && connectionId < state.ConnectionId)
            return true;
        return state.ClosedConnectionId != 0 && connectionId <= state.ClosedConnectionId;
    }

    // Remove after Core 31723f7418 is deployed.
    // Core 1.32.0 reports the resolved numeric loopback IP (127.0.0.1 / [::1]) in
    // reconnect monitor events for a connect intent registered as localhost:<port>.
    // Map numeric loopback events back to the active localhost:<port> intent while
    // continuing to ignore late events for removed endpoints.
    internal static string? ResolveConnectedMonitorEndpoint(
        IReadOnlySet<string> connectedEndpoints,
        string normalizedEventEndpoint
    )
    {
        if (normalizedEventEndpoint.Length == 0)
            return null;
        if (connectedEndpoints.Contains(normalizedEventEndpoint))
            return normalizedEventEndpoint;
        if (
            !Uri.TryCreate(normalizedEventEndpoint, UriKind.Absolute, out var uri)
            || !ZLinkEndpointNotation.IsAuthorityScheme(uri.Scheme)
            || uri.Port <= 0
        )
            return null;
        var host = StripIpv6Brackets(uri.Host);
        if (!IPAddress.TryParse(host, out var ip) || !IPAddress.IsLoopback(ip))
            return null;
        var localhostAlias = $"{uri.Scheme}://localhost:{uri.Port}";
        return connectedEndpoints.Contains(localhostAlias) ? localhostAlias : null;
    }

    private bool ApplyAttemptsSnapshotOnLane(IReadOnlyList<ConnectionAttempt> attempts)
    {
        var next = new Dictionary<string, ConnectionAttemptState>(StringComparer.Ordinal);
        foreach (var attempt in attempts)
        {
            var endpoint = ZLinkEndpointNotation.Normalize(attempt.Endpoint);
            if (endpoint.Length == 0)
                continue;
            next[endpoint] = attempt.State;
        }

        var changed = next.Count != _attemptsByEndpoint.Count;
        if (!changed)
        {
            foreach (var (endpoint, state) in next)
            {
                if (
                    !_attemptsByEndpoint.TryGetValue(endpoint, out var existing)
                    || existing != state
                )
                {
                    changed = true;
                    break;
                }
            }
        }
        if (changed)
        {
            _attemptsByEndpoint.Clear();
            foreach (var (endpoint, state) in next)
                _attemptsByEndpoint[endpoint] = state;
        }
        return changed;
    }

    private IReadOnlyList<ZLinkClientServerConnectionSnapshot> SnapshotConnectionsOnLane()
    {
        // Snapshot queries must never mutate _attemptsByEndpoint,
        // otherwise a query that observes a transition before RunReceiveLoopAsync
        // would swallow the edge and suppress StateChanged notifications.
        Dictionary<string, ConnectionAttemptState> attemptsView = _attemptsByEndpoint;
        if (!_disposing)
        {
            try
            {
                var live = _dealer.ConnectionAttemptsSnapshot();
                attemptsView = new Dictionary<string, ConnectionAttemptState>(
                    live.Count,
                    StringComparer.Ordinal
                );
                foreach (var attempt in live)
                {
                    var normalized = ZLinkEndpointNotation.Normalize(attempt.Endpoint);
                    if (normalized.Length != 0)
                        attemptsView[normalized] = attempt.State;
                }
            }
            catch (ObjectDisposedException) { }
        }

        var endpoints = new HashSet<string>(_connectedEndpoints, StringComparer.Ordinal);
        foreach (var endpoint in _automaticByEndpoint.Keys)
        {
            if (
                _mergedLocalManualEndpoint is not null
                && _localServer is { } local
                && _automaticByEndpoint.TryGetValue(endpoint, out var desc)
                && desc.ServerRid == local.ServerRid
                && desc.LifecycleGeneration == local.LifecycleGeneration
            )
                continue;
            endpoints.Add(endpoint);
        }

        var result = new List<ZLinkClientServerConnectionSnapshot>(endpoints.Count);
        foreach (var endpoint in endpoints)
        {
            var autoDesc = FindAutomaticDescriptorForEndpointOnLane(endpoint);
            _monitorByEndpoint.TryGetValue(endpoint, out var mon);
            var hasAttempt = attemptsView.TryGetValue(endpoint, out var attemptState);

            // When not connected (ConnectionAttemptsSnapshot != Connected or
            // monitor ConnectionId == 0), prefer the automatic descriptor's current ServerRid
            // over a stale monitor RID so a restarted Server never shows its old RID paired
            // with its new lifecycle generation even before the Disconnected monitor event drains.
            // Manual targets have no descriptor and continue to retain their last known monitor RID.
            var isCoreConnected = hasAttempt && attemptState == ConnectionAttemptState.Connected;
            var isLiveMonitor = isCoreConnected && mon is not null && mon.ConnectionId != 0;
            var serverRid = isLiveMonitor
                ? (mon!.ServerRid ?? autoDesc?.ServerRid)
                : (autoDesc?.ServerRid ?? mon?.ServerRid);
            // Spec 01-runtime-monitoring §5: a manual target that has never connected has no
            // known RID and is omitted from Targets (never write an endpoint in place of RID).
            if (serverRid is null || serverRid.Value.Size == 0)
                continue;

            var weight = mon is not null ? mon.Weight : DefaultPeerWeight;

            ZLinkClientServerServerState peerState;
            bool ready;
            if (
                autoDesc?.State
                is ZLinkFrameworkRuntimeState.Draining
                    or ZLinkFrameworkRuntimeState.Relocating
                    or ZLinkFrameworkRuntimeState.Relocated
            )
            {
                peerState = ZLinkClientServerServerState.Draining;
                ready = false;
            }
            else if (isCoreConnected)
            {
                peerState = ZLinkClientServerServerState.Ready;
                ready = true;
            }
            else if (hasAttempt && attemptState == ConnectionAttemptState.Connecting)
            {
                peerState = ZLinkClientServerServerState.Connecting;
                ready = false;
            }
            else
            {
                peerState = ZLinkClientServerServerState.Disconnected;
                ready = false;
            }

            result.Add(
                new ZLinkClientServerConnectionSnapshot(
                    endpoint,
                    serverRid,
                    autoDesc?.LifecycleGeneration ?? 0,
                    autoDesc?.DescriptorRevision ?? 0,
                    weight,
                    ready,
                    peerState,
                    autoDesc is not null ? "automatic" : "manual",
                    LastFailure: null
                )
            );
        }

        result.Sort(
            static (left, right) =>
            {
                var rid = StringComparer.Ordinal.Compare(
                    left.ServerRid?.ToHex(),
                    right.ServerRid?.ToHex()
                );
                return rid != 0
                    ? rid
                    : StringComparer.Ordinal.Compare(left.Endpoint, right.Endpoint);
            }
        );
        return result;
    }

    private ZLinkClientServerServerDescriptor? FindAutomaticDescriptorForEndpointOnLane(
        string endpoint
    )
    {
        if (_automaticByEndpoint.TryGetValue(endpoint, out var direct))
            return direct;
        if (
            _mergedLocalManualEndpoint is not null
            && StringComparer.Ordinal.Equals(endpoint, _mergedLocalManualEndpoint)
            && _localServer is { } local
        )
        {
            foreach (var desc in _automaticByEndpoint.Values)
            {
                if (
                    desc.ServerRid == local.ServerRid
                    && desc.LifecycleGeneration == local.LifecycleGeneration
                )
                    return desc;
            }
        }
        return null;
    }

    // Spec 03-client-server-channel §3.1: same-process loopback merge rule.
    // Numeric loopback addresses match only when in the same address family as the listener.
    // The merged connection uses the address written in the manual endpoint.
    internal static bool IsSameProcessLoopbackMatch(
        string normalizedManualEndpoint,
        string normalizedBoundEndpoint
    )
    {
        if (
            !Uri.TryCreate(normalizedManualEndpoint, UriKind.Absolute, out var manualUri)
            || !Uri.TryCreate(normalizedBoundEndpoint, UriKind.Absolute, out var boundUri)
        )
            return false;

        if (
            !StringComparer.Ordinal.Equals(manualUri.Scheme, boundUri.Scheme)
            || !ZLinkEndpointNotation.IsAuthorityScheme(manualUri.Scheme)
            || manualUri.Port <= 0
            || manualUri.Port != boundUri.Port
        )
            return false;

        var boundHost = StripIpv6Brackets(boundUri.Host);
        AddressFamily? boundFamily;
        if (IPAddress.TryParse(boundHost, out var boundIp))
        {
            if (boundIp.AddressFamily == AddressFamily.InterNetwork)
            {
                if (!boundIp.Equals(IPAddress.Any) && !IPAddress.IsLoopback(boundIp))
                    return false;
                boundFamily = AddressFamily.InterNetwork;
            }
            else if (boundIp.AddressFamily == AddressFamily.InterNetworkV6)
            {
                if (!boundIp.Equals(IPAddress.IPv6Any) && !IPAddress.IsLoopback(boundIp))
                    return false;
                boundFamily = AddressFamily.InterNetworkV6;
            }
            else
            {
                return false;
            }
        }
        else if (string.Equals(boundHost, "localhost", StringComparison.OrdinalIgnoreCase))
        {
            boundFamily = null;
        }
        else
        {
            return false;
        }

        var manualHost = StripIpv6Brackets(manualUri.Host);
        if (string.Equals(manualHost, "localhost", StringComparison.OrdinalIgnoreCase))
            return true;

        if (IPAddress.TryParse(manualHost, out var manualIp) && IPAddress.IsLoopback(manualIp))
            return boundFamily is null || manualIp.AddressFamily == boundFamily.Value;

        return false;
    }

    private static string StripIpv6Brackets(string host) =>
        host.Length >= 2 && host[0] == '[' && host[^1] == ']' ? host[1..^1] : host;

    private bool TryEnterSubmit()
    {
        while (true)
        {
            var current = Volatile.Read(ref _submitState);
            if ((current & ClosedBit) != 0)
                return false;
            if (Interlocked.CompareExchange(ref _submitState, current + 1, current) == current)
                return true;
        }
    }

    private void ExitSubmit()
    {
        if (Interlocked.Decrement(ref _submitState) == ClosedBit)
            Volatile.Read(ref _submitsDrained)?.TrySetResult();
    }

    private ValueTask CloseSubmitGateAsync()
    {
        var drained = EnsureSource(ref _submitsDrained);
        var previous = Interlocked.Or(ref _submitState, ClosedBit);
        if ((previous & ~ClosedBit) == 0)
            return ValueTask.CompletedTask;
        return new ValueTask(drained.Task);
    }

    private void BeginSentRequest() => _sentRequests.Begin();

    private void EndSentRequest() => _sentRequests.End();

    /// <summary>Waits until every request that left this client has its result.</summary>
    internal Task WaitForSentRequestsAsync() => _sentRequests.WaitAsync();

    private static TaskCompletionSource EnsureSource(ref TaskCompletionSource? source)
    {
        var existing = Volatile.Read(ref source);
        if (existing is not null)
            return existing;
        var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return Interlocked.CompareExchange(ref source, created, null) ?? created;
    }

    private static ZLinkEnvelopeHeader? TryReadRecordHeader(Message record)
    {
        try
        {
            return ZLinkEnvelopeCodec.DecodeHeader(
                ZLinkEnvelopeCodec.DecodeChannelRecord(record),
                validateFlow: false
            );
        }
        catch (ZLinkEnvelopeProtocolException)
        {
            return null;
        }
    }

    private void NotifyStateChanged()
    {
        var handlers = StateChanged;
        if (handlers is null)
            return;
        foreach (Action subscriber in handlers.GetInvocationList())
        {
            try
            {
                subscriber();
            }
            catch (Exception exception)
            {
                _errorSink.ReportRuntimeTaskException(
                    $"client-server-client-state-changed:{_channelName}",
                    exception
                );
            }
        }
    }

    private void RunState(Action action) => AwaitStateLane(_lane.RunAsync(action));

    private T RunState<T>(Func<T> action) => AwaitStateLane(_lane.RunAsync(action));

    internal sealed class EndpointMonitorState
    {
        internal RoutingId? ServerRid;
        internal ulong ConnectionId;
        internal ulong ClosedConnectionId;
        internal int Weight = DefaultPeerWeight;
        internal bool RetainAfterAutomaticRemoval;
    }

    private readonly record struct LocalServerInfo(
        RoutingId ServerRid,
        ulong LifecycleGeneration,
        string AdvertisedEndpoint,
        string BoundEndpoint,
        bool ConnectByDefault
    );
}

internal sealed record ZLinkClientServerConnectionSnapshot(
    string Endpoint,
    RoutingId? ServerRid,
    ulong? LifecycleGeneration,
    ulong? DescriptorRevision,
    int Weight,
    bool Ready,
    ZLinkClientServerServerState State,
    string DescriptorSource,
    string? LastFailure
);
