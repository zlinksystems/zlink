using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Channels;

internal sealed record ZLinkFanoutConnectionPlan(
    ZLinkFanoutPublisherDescriptor Descriptor,
    bool Connect,
    ZLinkFanoutPublisherConnectionState State,
    string? LastFailure = null
);

/// <summary>
/// Owns every physical automatic subscriber connection for one ChannelName.
/// Each publisher identity gets one SUB socket, receive loop and liveness
/// deadline so activity from another publisher cannot keep it ready.
/// </summary>
internal sealed class ZLinkAutomaticFanoutSubscriberRuntime : IAsyncDisposable
{
    private static readonly TimeSpan InboundLivenessPollInterval = TimeSpan.FromMilliseconds(250);
    private static readonly TimeSpan ReconnectDelay = TimeSpan.FromSeconds(1);
    private readonly ZLinkChannelName _channelName;
    private readonly IZLinkBackendRuntimeContext _context;
    private readonly IZLinkSocketConfig _socketConfig;
    private readonly IReadOnlySet<string> _applicationTopics;
    private readonly ZLinkChannelReceiveLoop _receiveLoop;
    private readonly ZLinkChannelApplicationDispatchQueue<ZLinkChannelReceiveLoop.FanoutDispatchWork> _applicationDispatch;
    private readonly ZLinkFanoutRuntimeService _monitoring;
    private readonly ZLinkApplicationJobQueue _applicationJobQueue;
    private readonly bool _ownsApplicationJobQueue;
    private readonly IZLinkRuntimeFailureReporter _errorSink;
    private readonly ZLinkRuntimeTaskRunner _taskRunner;
    private readonly CancellationToken _runtimeStopToken;
    private readonly TimeProvider _time;
    private readonly ZLinkStateLane _lane = new();
    private readonly Dictionary<
        (RoutingId PublisherRid, ulong LifecycleGeneration),
        Connection
    > _connections = [];
    private IReadOnlyList<ZLinkFanoutPublisherConnectionSnapshot> _excluded =
        Array.Empty<ZLinkFanoutPublisherConnectionSnapshot>();
    private ZLinkLocationRuntimeSnapshot _location = new(
        ZLinkLocationRuntimeSnapshot.UnknownState,
        null,
        null
    );
    private Task? _disposeTask;
    private bool IsDisposing => Volatile.Read(ref _disposeTask) is not null;
    private long _socketCreationCount;

    internal long SocketCreationCount => Volatile.Read(ref _socketCreationCount);

    internal ZLinkAutomaticFanoutSubscriberRuntime(
        string channelName,
        IZLinkBackendRuntimeContext context,
        IZLinkSocketConfig socketConfig,
        IReadOnlySet<string> applicationTopics,
        ZLinkChannelReceiveLoop receiveLoop,
        ZLinkFanoutRuntimeService monitoring,
        IZLinkRuntimeFailureReporter errorSink,
        ZLinkRuntimeTaskRunner taskRunner,
        CancellationToken runtimeStopToken,
        CancellationToken forceStopToken = default,
        TimeProvider? timeProvider = null,
        ZLinkApplicationJobQueue? applicationJobQueue = null
    )
    {
        _channelName = ZLinkChannelName.FromBoundary(channelName, nameof(channelName));
        _context = context;
        _socketConfig = socketConfig;
        _applicationTopics = applicationTopics.ToHashSet(StringComparer.Ordinal);
        _receiveLoop = receiveLoop;
        _monitoring = monitoring;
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
        _errorSink = errorSink;
        _taskRunner = taskRunner;
        _runtimeStopToken = runtimeStopToken;
        _time = timeProvider ?? TimeProvider.System;
        _applicationDispatch = receiveLoop.CreateFanoutDispatchQueue(
            channelName,
            errorSink,
            runtimeStopToken,
            forceStopToken
        );
    }

    internal async ValueTask ReplaceAsync(
        IReadOnlyList<ZLinkFanoutConnectionPlan> plans,
        ZLinkLocationRuntimeSnapshot location
    )
    {
        ObjectDisposedException.ThrowIf(IsDisposing, this);
        var desired = plans
            .Where(static plan => plan.Connect)
            .ToDictionary(static plan => IdentityKey(plan.Descriptor));
        var removed = await _lane
            .RunAsync(() =>
            {
                ObjectDisposedException.ThrowIf(IsDisposing, this);
                List<(
                    (RoutingId PublisherRid, ulong LifecycleGeneration) Key,
                    Connection Connection
                )> removed = [];
                _location = location;
                _excluded = plans
                    .Where(static plan => !plan.Connect)
                    .Select(static plan =>
                        Snapshot(plan.Descriptor, false, false, plan.State, plan.LastFailure)
                    )
                    .ToArray();

                foreach (var (key, connection) in _connections.ToArray())
                {
                    if (
                        desired.Remove(key, out var plan)
                        && string.Equals(
                            connection.Endpoint,
                            plan.Descriptor.Endpoint,
                            StringComparison.Ordinal
                        )
                    )
                    {
                        connection.UpdateDescriptor(plan.Descriptor);
                        continue;
                    }

                    if (plan is not null)
                        desired[key] = plan;
                    removed.Add((key, connection));
                }

                PublishSnapshotNoLock();
                return removed;
            })
            .ConfigureAwait(false);

        foreach (var (key, connection) in removed)
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            await _lane.RunAsync(() => _connections.Remove(key)).ConfigureAwait(false);
        }
        await _lane
            .RunAsync(() =>
            {
                ObjectDisposedException.ThrowIf(IsDisposing, this);
                foreach (var (key, plan) in desired)
                {
                    var connection = new Connection(this, plan.Descriptor);
                    _connections.Add(key, connection);
                    StartConnection(connection);
                }
                PublishSnapshotNoLock();
            })
            .ConfigureAwait(false);
    }

    internal async ValueTask ClearAsync(ZLinkLocationRuntimeSnapshot location)
    {
        var removed = await _lane
            .RunAsync(() =>
            {
                if (IsDisposing)
                    return Array.Empty<(
                        (RoutingId PublisherRid, ulong LifecycleGeneration) Key,
                        Connection Connection
                    )>();
                _location = location;
                _excluded = Array.Empty<ZLinkFanoutPublisherConnectionSnapshot>();
                var removed = _connections
                    .Select(static entry => (Key: entry.Key, Connection: entry.Value))
                    .ToArray();
                PublishSnapshotNoLock();
                return removed;
            })
            .ConfigureAwait(false);

        foreach (var (key, connection) in removed)
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            await _lane.RunAsync(() => _connections.Remove(key)).ConfigureAwait(false);
        }
        await _lane.RunAsync(PublishSnapshotNoLock).ConfigureAwait(false);
    }

    internal void RecordLocationFailure(DateTimeOffset? lastSuccessAt, DateTimeOffset failureAt)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                _location = new ZLinkLocationRuntimeSnapshot(
                    ZLinkLocationRuntimeSnapshot.DegradedState,
                    lastSuccessAt,
                    failureAt
                );
                PublishSnapshotNoLock();
            })
        );
    }

    public ValueTask DisposeAsync() =>
        new(ZLinkRuntimeTaskRunner.RunDisposal(ref _disposeTask, DisposeCoreAsync));

    private async Task DisposeCoreAsync()
    {
        var connections = await _lane
            .RunAsync(() =>
            {
                var connections = _connections
                    .Select(static entry => (Key: entry.Key, Connection: entry.Value))
                    .ToArray();
                _excluded = Array.Empty<ZLinkFanoutPublisherConnectionSnapshot>();
                PublishSnapshotNoLock();
                return connections;
            })
            .ConfigureAwait(false);
        var failures = new ZLinkFailureCollector();
        foreach (var (key, connection) in connections)
        {
            await failures
                .CaptureAsync(async () =>
                {
                    await connection.DisposeAsync().ConfigureAwait(false);
                    await _lane.RunAsync(() => _connections.Remove(key)).ConfigureAwait(false);
                })
                .ConfigureAwait(false);
        }
        failures.ThrowIfAny();
        await failures.CaptureAsync(_applicationDispatch.DisposeAsync).ConfigureAwait(false);
        if (_ownsApplicationJobQueue)
            failures.Capture(_applicationJobQueue.Dispose);
        failures.ThrowIfAny();
    }

    private void ConnectionChanged()
    {
        if (_lane.IsOnLane)
        {
            PublishSnapshotNoLock();
            return;
        }

        AwaitStateLane(_lane.RunAsync(PublishSnapshotNoLock));
    }

    private static void StartConnection(Connection connection)
    {
        if (ExecutionContext.IsFlowSuppressed())
        {
            connection.Start();
            return;
        }

        using (ExecutionContext.SuppressFlow())
            connection.Start();
    }

    private void PublishSnapshotNoLock()
    {
        var publishers = _connections
            .Values.Select(static connection => connection.Read())
            .Concat(_excluded)
            .ToArray();
        _monitoring.RecordSnapshot(_channelName.Value, publishers, _location);
    }

    private static (RoutingId PublisherRid, ulong LifecycleGeneration) IdentityKey(
        ZLinkFanoutPublisherDescriptor descriptor
    ) => (descriptor.PublisherRid, descriptor.LifecycleGeneration);

    private static ZLinkFanoutPublisherConnectionSnapshot Snapshot(
        ZLinkFanoutPublisherDescriptor descriptor,
        bool connectionIntent,
        bool ready,
        ZLinkFanoutPublisherConnectionState state,
        string? lastFailure
    ) =>
        new(
            descriptor.PublisherRid,
            descriptor.LifecycleGeneration,
            descriptor.DescriptorRevision,
            descriptor.Endpoint,
            connectionIntent,
            ready,
            state,
            lastFailure
        );

    private sealed class Connection(
        ZLinkAutomaticFanoutSubscriberRuntime owner,
        ZLinkFanoutPublisherDescriptor descriptor
    ) : IAsyncDisposable
    {
        private readonly ZLinkStateLane _lane = new();
        private readonly CancellationTokenSource _stop =
            CancellationTokenSource.CreateLinkedTokenSource(owner._runtimeStopToken);
        private ZLinkFanoutPublisherDescriptor _descriptor = descriptor;
        private ZLinkFanoutPublisherConnectionState _state =
            ZLinkFanoutPublisherConnectionState.Connecting;
        private ZLinkReceiveClock _receiveClock = new(owner._time);
        private long _lastActivity;
        private string? _lastFailure;
        private bool _ready;
        private Task? _loop;
        private ZLinkReceiveSocketOwner? _socketOwner;
        private Task? _disposeTask;

        internal string Endpoint
        {
            get => AwaitStateLane(_lane.RunAsync(() => _descriptor.Endpoint));
        }

        internal void Start()
        {
            AwaitStateLane(_lane.RunAsync(StartCore));
        }

        internal void UpdateDescriptor(ZLinkFanoutPublisherDescriptor value)
        {
            AwaitStateLane(_lane.RunAsync(() => _descriptor = value));
            owner.ConnectionChanged();
        }

        internal ZLinkFanoutPublisherConnectionSnapshot Read()
        {
            return AwaitStateLane(
                _lane.RunAsync(() => Snapshot(_descriptor, true, _ready, _state, _lastFailure))
            );
        }

        private void StartCore()
        {
            if (ExecutionContext.IsFlowSuppressed())
            {
                _loop = Task.Run(RunAsync, CancellationToken.None);
                return;
            }

            using (ExecutionContext.SuppressFlow())
                _loop = Task.Run(RunAsync, CancellationToken.None);
        }

        private async Task RunAsync()
        {
            var reconnecting = false;
            while (!_stop.IsCancellationRequested)
            {
                await SetStateAsync(
                        reconnecting
                            ? ZLinkFanoutPublisherConnectionState.Reconnecting
                            : ZLinkFanoutPublisherConnectionState.Connecting,
                        ready: false,
                        failure: await ReadLastFailureAsync().ConfigureAwait(false)
                    )
                    .ConfigureAwait(false);
                reconnecting = true;
                await RunAttemptAsync(_stop.Token).ConfigureAwait(false);
                if (_stop.IsCancellationRequested)
                    break;
                var lastFailure = await ReadLastFailureAsync().ConfigureAwait(false);
                await SetStateAsync(
                        ZLinkFanoutPublisherConnectionState.Disconnected,
                        ready: false,
                        failure: lastFailure ?? "subscriber connection ended"
                    )
                    .ConfigureAwait(false);
                try
                {
                    await Task.Delay(ReconnectDelay, owner._time, _stop.Token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }

        private async Task RunAttemptAsync(CancellationToken cancellationToken)
        {
            using var attempt = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            try
            {
                var socket = owner._context.CreateSubscriberSocket();
                var socketOwner = _socketOwner = new ZLinkReceiveSocketOwner(socket.DisposeAsync);
                Interlocked.Increment(ref owner._socketCreationCount);
                ZLinkChannelBundleFactory.ApplySocketConfig(socket.Options, owner._socketConfig);
                ZLinkFanoutSubscriptionPolicy.Apply(socket, owner._applicationTopics);
                socket.Connect(
                    await _lane.RunAsync(() => _descriptor.Endpoint).ConfigureAwait(false)
                );
                await _lane
                    .RunAsync(() =>
                    {
                        // The last attempt can end while its receive waits for a permit.
                        _receiveClock = new ZLinkReceiveClock(owner._time);
                        _lastActivity = _receiveClock.GetTimestamp();
                        _lastFailure = null;
                    })
                    .ConfigureAwait(false);

                using (ExecutionContext.SuppressFlow())
                    socketOwner.Start(
                        owner._taskRunner,
                        $"fanout-subscriber:{owner._channelName}",
                        _ => Receive(socket, attempt.Token)
                    );
                var watchdog = WatchInboundAsync(attempt);
                _ = await Task.WhenAny(socketOwner.ReceiveEnded, watchdog).ConfigureAwait(false);
                await attempt.CancelAsync().ConfigureAwait(false);
                await AwaitAttemptTaskAsync(watchdog).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
            catch (Exception exception)
            {
                await _lane.RunAsync(() => _lastFailure = exception.Message).ConfigureAwait(false);
            }
            finally
            {
                if (_socketOwner is { } socketOwner)
                    try
                    {
                        await attempt.CancelAsync().ConfigureAwait(false);
                        await socketOwner.CloseAsync().ConfigureAwait(false);
                        _socketOwner = null;
                    }
                    catch (Exception exception)
                    {
                        await _lane
                            .RunAsync(() => _lastFailure ??= exception.Message)
                            .ConfigureAwait(false);
                        owner._errorSink.ReportRuntimeTaskException(
                            nameof(RunAttemptAsync),
                            exception
                        );
                        throw;
                    }
            }
        }

        // The attempt's failure record keeps the receive loop's failure, as it keeps the
        // attempt's own.
        private async ValueTask Receive(ISubSocket socket, CancellationToken cancellationToken)
        {
            try
            {
                await owner
                    ._receiveLoop.RunFanoutConnectionLoop(
                        owner._channelName.Value,
                        socket,
                        _receiveClock,
                        OnActivity,
                        () => SetFailure("invalid fanout liveness beacon"),
                        owner._applicationJobQueue,
                        owner._applicationDispatch,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception exception)
            {
                SetFailure(exception.Message);
            }
        }

        private async Task WatchInboundAsync(CancellationTokenSource attempt)
        {
            while (!attempt.IsCancellationRequested)
            {
                await Task.Delay(InboundLivenessPollInterval, owner._time, attempt.Token)
                    .ConfigureAwait(false);
                var silence = await _lane
                    .RunAsync(() =>
                        owner._time.GetElapsedTime(_lastActivity, _receiveClock.GetTimestamp())
                    )
                    .ConfigureAwait(false);
                if (!ZLinkFanoutLivenessProtocol.IsInboundTimedOut(silence))
                    continue;
                await _lane
                    .RunAsync(() => _lastFailure = "fanout publisher inbound timeout")
                    .ConfigureAwait(false);
                await attempt.CancelAsync().ConfigureAwait(false);
                return;
            }
        }

        private void OnActivity()
        {
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    _lastActivity = _receiveClock.GetTimestamp();
                    _ready = true;
                    _state = ZLinkFanoutPublisherConnectionState.Ready;
                    _lastFailure = null;
                })
            );
            owner.ConnectionChanged();
        }

        private async ValueTask SetStateAsync(
            ZLinkFanoutPublisherConnectionState state,
            bool ready,
            string? failure
        )
        {
            await _lane
                .RunAsync(() =>
                {
                    _state = state;
                    _ready = ready;
                    _lastFailure = failure;
                })
                .ConfigureAwait(false);
            owner.ConnectionChanged();
        }

        private ValueTask<string?> ReadLastFailureAsync() => _lane.RunAsync(() => _lastFailure);

        private void SetFailure(string failure) =>
            AwaitStateLane(_lane.RunAsync(() => _lastFailure = failure));

        public ValueTask DisposeAsync() =>
            new(ZLinkRuntimeTaskRunner.RunDisposal(ref _disposeTask, DisposeCoreAsync));

        private async Task DisposeCoreAsync()
        {
            await _stop.CancelAsync().ConfigureAwait(false);
            if (_loop is not null)
                try
                {
                    await _loop.ConfigureAwait(false);
                }
                catch (OperationCanceledException) { }
                finally
                {
                    _loop = null;
                }
            if (_socketOwner is not null)
            {
                await _socketOwner.CloseAsync().ConfigureAwait(false);
                _socketOwner = null;
            }
            _stop.Dispose();
            await _lane.DisposeAsync().ConfigureAwait(false);
        }

        private static async Task AwaitAttemptTaskAsync(Task task)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
        }
    }
}
