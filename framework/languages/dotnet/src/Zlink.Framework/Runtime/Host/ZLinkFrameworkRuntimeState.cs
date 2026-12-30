using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Timers;

namespace Zlink.Framework.Runtime.Host;

internal sealed class ZLinkFrameworkComponentState : IAsyncDisposable
{
    private readonly ZLinkStateLane _stateLane = new();
    private readonly IDisposable _pressureMetricRegistration;
    private Task? _disposeTask;
    private readonly Func<CancellationToken, ValueTask>? _drainRelocationTargets;
    private int _operationFenced;

    public ZLinkFrameworkComponentState(
        IZLinkBackendRuntimeContext context,
        ZLinkFrameworkRegistration registration,
        IServiceProvider services,
        ZLinkRuntimeErrorSink errorSink,
        object executionOwner,
        ZLinkApplicationJobQueueCapacity applicationJobQueueCapacity,
        ZLinkListenerRecords listenerRecords,
        Func<CancellationToken, ValueTask>? drainRelocationTargets = null,
        ZLinkTelemetrySubmission? telemetrySubmission = null
    )
    {
        ListenerRecords = listenerRecords;
        _drainRelocationTargets = drainRelocationTargets;
        Context = context;
        Registration = registration;
        ErrorSink = errorSink;
        ApplicationJobQueue = new ZLinkApplicationJobQueue(
            applicationJobQueueCapacity,
            receiveFlowFailureReporter: exception =>
                errorSink.ReportRuntimeTaskException(
                    "application-job-queue-receive-flow",
                    exception
                ),
            logger: services.GetService<ILogger<ZLinkApplicationJobQueue>>(),
            telemetrySubmission: telemetrySubmission,
            loggerFailureSink: errorSink,
            jobMemoryLimitBytes: ZLinkApplicationJobQueueCapacityResolver.ResolveJobMemoryLimit(
                context.GetCoreHwmBudgetSnapshot().ResolvedMemoryLimitBytes
            )
        );
        OutboundStop = CancellationTokenSource
            .CreateLinkedTokenSource(StopTokenSource.Token, ForceStopTokenSource.Token)
            .Token;
        context.ConfigureApplicationJobQueue(ApplicationJobQueue);
        Capacity = new ZLinkHostCapacityProjection(
            context,
            registration.InboundDispatchOptions,
            ApplicationJobQueue
        );
        TimerScheduler = new ZLinkTimerScheduler(registration.TimeProvider);
        TaskRunner = new ZLinkRuntimeTaskRunner(
            ErrorSink,
            StopTokenSource.Token,
            executionOwner,
            ownsSupervisor: true
        );
        _pressureMetricRegistration = ZLinkRuntimeMetrics.RegisterApplicationJobQueuePressure(
            ApplicationJobQueue.GetPressureMetrics
        );
    }

    public IZLinkBackendRuntimeContext Context { get; }

    public ZLinkFrameworkRegistration Registration { get; }

    internal ZLinkApplicationJobQueue ApplicationJobQueue { get; }

    internal ZLinkHostCapacityProjection Capacity { get; }

    public CancellationTokenSource StopTokenSource { get; } = new();

    internal CancellationToken OutboundStop { get; }

    internal CancellationTokenSource ForceStopTokenSource { get; } = new();

    internal CancellationTokenSource BoundSessionStopTokenSource { get; } = new();

    public ZLinkTimerScheduler TimerScheduler { get; }

    public ZLinkRuntimeTaskRunner TaskRunner { get; }

    internal Task WaitForDeferredActorJoinsAsync() =>
        TaskRunner.WaitForDetachedAsync(ZLinkDeferredActorJoin.TaskTag);

    public ZLinkRuntimeErrorSink ErrorSink { get; }

    public bool IsOperationFenced => Volatile.Read(ref _operationFenced) != 0;

    public void FenceOperations() => Interlocked.Exchange(ref _operationFenced, 1);

    public Dictionary<ZLinkChannelName, ZLinkChannelRuntimeBundle> SubscriberBundles { get; } = [];

    public Dictionary<ZLinkChannelName, ZLinkChannelRuntimeBundle> PublisherBundles { get; } = [];

    public Dictionary<
        ZLinkChannelName,
        ZLinkAutomaticFanoutSubscriberRuntime
    > AutomaticFanoutSubscriberRuntimes { get; } = [];

    // Written only by the state factory before the runtime publishes Running;
    // read-only afterwards, so message paths read it without a lane turn.
    public Dictionary<
        ZLinkChannelName,
        ZLinkClientServerClientRuntime
    > ClientServerClientRuntimes { get; } = [];

    public Dictionary<
        ZLinkChannelName,
        ZLinkChannelRuntimeBundle
    > ClientServerServerBundles { get; } = [];

    // Written only by the state factory before the runtime publishes Running;
    // read-only afterwards, so message paths read it without a lane turn.
    public Dictionary<ZLinkSpotNodeName, ZLinkSpotNodeRuntime> SpotNodes { get; } = [];

    // Channel routing is fixed after startup. Keeping the resolved runtime in
    // the state avoids scanning every SpotNode and taking SyncRoot on each
    // application send.
    public Dictionary<ZLinkChannelName, ZLinkSpotNodeRuntime> RouteMeshNodesByChannel { get; } = [];

    public Dictionary<ZLinkStreamNodeName, ZLinkStreamNodeRuntime> StreamNodes { get; } = [];

    internal ZLinkStreamRuntimeManager? StreamRuntimeManager { get; set; }

    // Bound listener records of this runtime generation, owned by the runtime.
    internal ZLinkListenerRecords ListenerRecords { get; }

    internal void BuildRouteMeshChannelIndex()
    {
        RunStateAsync(BuildRouteMeshChannelIndexOnLane).GetAwaiter().GetResult();
    }

    private void BuildRouteMeshChannelIndexOnLane()
    {
        foreach (var registration in Registration.SpotNodes.Values)
        {
            if (!SpotNodes.TryGetValue(registration.SpotNodeName, out var nodeRuntime))
                continue;

            foreach (var membership in registration.ChannelMemberships)
            {
                if (!RouteMeshNodesByChannel.TryGetValue(membership.ChannelName, out var existing))
                {
                    RouteMeshNodesByChannel.Add(membership.ChannelName, nodeRuntime);
                    continue;
                }

                if (!ReferenceEquals(existing, nodeRuntime))
                    throw new ZLinkConfigurationException(
                        $"ChannelName '{membership.ChannelName}' is registered by "
                            + $"more than one process-local RouteMesh "
                            + $"('{existing.Registration.SpotNodeName}' and "
                            + $"'{nodeRuntime.Registration.SpotNodeName}')."
                    );
            }
        }
    }

    // All former SyncRoot-protected component dictionaries share this lane.
    // The dispose gate remains separate because it serializes the external
    // disposal protocol and intentionally spans asynchronous resource cleanup.
    internal ValueTask<T> RunStateAsync<T>(Func<T> work) => _stateLane.RunAsync(work);

    internal ValueTask<T> RunStateAsync<TState, T>(Func<TState, T> work, TState state) =>
        _stateLane.RunAsync(work, state);

    internal ValueTask RunStateAsync(Action work) => _stateLane.RunAsync(work);

    public ZLinkSpotNodeRuntime? FindSpotNodeByRoutingId(string meshName, RoutingId nodeRid)
    {
        return RunStateAsync(() =>
                SpotNodes.Values.FirstOrDefault(candidate =>
                    ZLinkFrameworkRuntime.ResolveSpotNodeMeshName(candidate) == meshName
                    && candidate.Node.RoutingId == nodeRid
                )
            )
            .GetAwaiter()
            .GetResult();
    }

    public void CancelActiveSpotOperations()
    {
        var nodes = RunStateAsync(() => SpotNodes.Values.ToArray()).GetAwaiter().GetResult();
        foreach (var node in nodes)
            node.CancelActiveOperations();
    }

    public async ValueTask ForceStopStreamSessionsAsync(CancellationToken cancellationToken)
    {
        var streams = RunStateAsync(() => StreamNodes.Values.ToArray()).GetAwaiter().GetResult();
        foreach (var stream in streams)
            stream.Socket.LimitLinger(TimeSpan.Zero);
        await Task.WhenAll(
                streams.Select(stream => stream.ForceStopSessionsAsync(cancellationToken).AsTask())
            )
            .ConfigureAwait(false);
    }

    public ValueTask DisposeAsync() =>
        DisposeAsync(
            Registration.TimeProvider.GetUtcNow()
                + ZLinkFrameworkMaintenanceRuntime.DefaultDeadline,
            Registration.TimeProvider.GetElapsedTime(0, Registration.TimeProvider.GetTimestamp())
                + ZLinkFrameworkMaintenanceRuntime.DefaultDeadline
        );

    internal ValueTask DisposeAsync(
        DateTimeOffset deadline,
        TimeSpan monotonicDeadline,
        CancellationToken? spotCloseSignal = null
    ) =>
        BeginDispose(
            CancellationToken.None,
            monotonicDeadline,
            new ZLinkSpotClosingDeadline(deadline, monotonicDeadline, spotCloseSignal)
        );

    internal ValueTask ForceStopAsync(
        CancellationToken cancellationToken,
        TimeSpan listenerCloseDeadline
    ) =>
        BeginDispose(
            cancellationToken,
            listenerCloseDeadline,
            ZLinkSpotClosingDeadline.After(
                ZLinkFrameworkMaintenanceRuntime.DefaultDeadline,
                Registration.TimeProvider
            )
        );

    private ValueTask BeginDispose(
        CancellationToken forceStopToken,
        TimeSpan listenerCloseDeadline,
        ZLinkSpotClosingDeadline spotCloseDeadline
    ) =>
        new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () => DisposeCoreAsync(forceStopToken, listenerCloseDeadline, spotCloseDeadline)
            )
        );

    private async Task DisposeCoreAsync(
        CancellationToken forceStopToken,
        TimeSpan listenerCloseDeadline,
        ZLinkSpotClosingDeadline spotCloseDeadline
    )
    {
        // Leave the dispose gate before any disposal step runs.
        await Task.Yield();
        var resources = await RunStateAsync(() =>
                new RuntimeResources(
                    SpotNodes.Values.ToArray(),
                    StreamNodes.Values.ToArray(),
                    ClientServerClientRuntimes.Values.ToArray(),
                    ClientServerServerBundles.Values.ToArray(),
                    PublisherBundles.Values.ToArray(),
                    AutomaticFanoutSubscriberRuntimes.Values.ToArray(),
                    SubscriberBundles.Values.ToArray()
                )
            )
            .ConfigureAwait(false);
        var failures = new List<Exception>();
        if (_drainRelocationTargets is not null)
        {
            // The deadline cancels Actor rollback work while the drain observes its terminal.
            using var registration = forceStopToken.Register(() =>
                Capture(ForceStopTokenSource.Cancel)
            );
            await CaptureAsync(() =>
                    TaskRunner.RunQueuedTurn(
                        static (drain, _) => drain.Callback(drain.Token),
                        (Callback: _drainRelocationTargets, Token: forceStopToken)
                    )
                )
                .ConfigureAwait(false);
        }
        if (forceStopToken.CanBeCanceled)
            Capture(ForceStopTokenSource.Cancel);
        // Each listener loop closes its router when it returns; the deadline reaches it
        // before the stop signal does.
        foreach (var bundle in resources.ClientServerServerBundles)
            bundle.SetListenerCloseDeadline(listenerCloseDeadline, Registration.TimeProvider);
        Capture(BoundSessionStopTokenSource.Cancel);
        Capture(StopTokenSource.Cancel);
        await WaitForDeferredActorJoinsAsync().ConfigureAwait(false);
        Capture(ApplicationJobQueue.Dispose);
        foreach (var stream in resources.StreamNodes)
        {
            Capture(() => stream.LimitLinger(listenerCloseDeadline));
            await CaptureAsync(stream.RequestStopAsync).ConfigureAwait(false);
        }

        foreach (var stream in resources.StreamNodes)
            await CaptureAsync(() =>
                    DisposeSafelyAsync(() =>
                        stream.DisposeAsync(forceStopToken, listenerCloseDeadline)
                    )
                )
                .ConfigureAwait(false);

        foreach (var runtime in resources.ClientServerClientRuntimes)
            await CaptureAsync(() => DisposeSafelyAsync(runtime.DisposeAsync))
                .ConfigureAwait(false);

        // A STREAM node's native session service is created from the shared
        // MeshNode. Destroy the dependent session service and socket before
        // destroying the MeshNode that owns their routing plane.
        foreach (var node in resources.SpotNodes)
            await CaptureAsync(() =>
                    DisposeSafelyAsync(() => node.DisposeAsync(spotCloseDeadline, forceStopToken))
                )
                .ConfigureAwait(false);

        // A receive loop closes its own socket when it returns, and Core refuses the options of
        // that close after the signal below. Join the loops before closing the context.
        foreach (var runtime in resources.AutomaticFanoutSubscriberRuntimes)
            await CaptureAsync(() => DisposeSafelyAsync(runtime.DisposeAsync))
                .ConfigureAwait(false);

        foreach (var bundle in resources.ClientServerServerBundles)
            await CaptureAsync(() => DisposeSafelyAsync(bundle.DisposeAsync)).ConfigureAwait(false);

        foreach (var bundle in resources.SubscriberBundles)
            await CaptureAsync(() => DisposeSafelyAsync(bundle.DisposeAsync)).ConfigureAwait(false);

        await CaptureAsync(TaskRunner.StopAsync).ConfigureAwait(false);

        // A forced stop returns the publishes that wait in Core; each bundle waits for its own.
        if (forceStopToken.CanBeCanceled)
            Capture(Context.Shutdown);
        foreach (var bundle in resources.PublisherBundles)
            await CaptureAsync(() => DisposeSafelyAsync(bundle.DisposeAsync)).ConfigureAwait(false);

        await CaptureAsync(TimerScheduler.DisposeAsync).ConfigureAwait(false);
        Capture(_pressureMetricRegistration.Dispose);
        if (StreamRuntimeManager is { } streamManager)
            await CaptureAsync(streamManager.DisposeAsync).ConfigureAwait(false);

        if (failures.All(ZLinkSpotClosingInvocation.IsDeadlineExceeded))
            await CaptureAsync(async () =>
                {
                    await Context.DisposeAsync().ConfigureAwait(false);
                    ErrorSink.Dispose();
                    // The stop token sources stay readable: late work still asks them, and a plain
                    // source without a timer or wait handle holds nothing to release.
                })
                .ConfigureAwait(false);

        if (failures.Count == 1)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures.Count > 1)
            throw new AggregateException(failures);
        return;

        async ValueTask CaptureAsync(Func<ValueTask> cleanup)
        {
            try
            {
                await cleanup().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                if (!ZLinkSpotClosingInvocation.IsDeadlineExceeded(exception))
                    ErrorSink.ReportRuntimeTaskException(nameof(DisposeCoreAsync), exception);
                lock (failures)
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
                ErrorSink.ReportRuntimeTaskException(nameof(DisposeCoreAsync), exception);
                lock (failures)
                    failures.Add(exception);
            }
        }
    }

    private sealed record RuntimeResources(
        ZLinkSpotNodeRuntime[] SpotNodes,
        ZLinkStreamNodeRuntime[] StreamNodes,
        ZLinkClientServerClientRuntime[] ClientServerClientRuntimes,
        ZLinkChannelRuntimeBundle[] ClientServerServerBundles,
        ZLinkChannelRuntimeBundle[] PublisherBundles,
        ZLinkAutomaticFanoutSubscriberRuntime[] AutomaticFanoutSubscriberRuntimes,
        ZLinkChannelRuntimeBundle[] SubscriberBundles
    );

    private static async ValueTask DisposeSafelyAsync(Func<ValueTask> dispose)
    {
        try
        {
            await dispose().ConfigureAwait(false);
        }
        catch (ObjectDisposedException) { }
    }
}
