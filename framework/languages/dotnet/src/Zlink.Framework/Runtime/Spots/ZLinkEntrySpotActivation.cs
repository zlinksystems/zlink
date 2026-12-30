using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Timers;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Spots;

internal sealed partial class ZLinkEntrySpotActivation
    : IZLinkEntrySpotContext,
        IZLinkCurrentSpotActivation,
        IZLinkSpotHandlerRegistrySink,
        IZLinkObjectExecutionRecord,
        IAsyncDisposable
{
    ZLinkObjectExecutionStatus IZLinkObjectExecutionRecord.ExecutionStatus =>
        _stopSource.IsCancellationRequested
            ? ZLinkObjectExecutionStatus.Stopped
            : _runtime.GetLocationExecutionStatus(this);

    ZLinkUserSpotExecutionMode IZLinkCurrentSpotActivation.ExecutionMode =>
        ZLinkUserSpotExecutionMode.PerActor;
    private static readonly AsyncLocal<ZLinkEntrySpotActivation?> Current = new();
    private readonly ZLinkSpotActorHandlerRegistry _actorHandlers;
    private readonly ZLinkSpotActorJoinRegistry _actorJoins = new();
    private readonly ZLinkSpotActorMembership _actors = new();
    private ZLinkSpotActivationDispatcher _dispatcher = null!;
    private readonly ZLinkEntrySpotHandlerExecutor _handlerExecutor;
    private readonly ZLinkScopedHandlerInstanceOwner _handlerInstances;
    private readonly ZLinkSpotHandlerInvoker _invoker;
    private readonly IZLinkBackendSpot _nativeSpot;
    private ZLinkSpotOutboundTransport _outbound = null!;
    private ZLinkSpotOutboundEndpoint _outboundEndpoint = null!;
    private readonly ZLinkSpotPacketRegistry _packets = new();
    private readonly ZLinkFrameworkRuntime _runtime;
    private readonly AsyncServiceScope _scope;
    internal ZLinkSerialExecutionQueue _serial = null!;
    private readonly CancellationTokenSource _stopSource = new();
    private readonly ZLinkSpotSubscriptionRegistry _subscriptions = new();
    private readonly ZLinkSpotTimerRegistry _timers;
    private readonly ZLinkStateLane _lane = new();
    private bool _configurationOpen = true;
    private Task? _finalization;
    private Task? _cancellation;

    public ZLinkEntrySpotActivation(
        ZLinkFrameworkRuntime runtime,
        IServiceProvider services,
        AsyncServiceScope scope,
        IZLinkBackendSpot nativeSpot,
        string spotId,
        Type entrySpotType,
        RoutingId nodeRid,
        string spotNodeName,
        string channelName,
        TimeSpan defaultRequestTimeout,
        ZLinkSpotOutboundTransport outbound,
        ZLinkTimerScheduler? timerScheduler = null
    )
    {
        _runtime = runtime;
        _timers = new ZLinkSpotTimerRegistry(
            () => runtime.Flow.CaptureEnabled,
            scheduler: timerScheduler
        );
        _nativeSpot = nativeSpot;
        SpotId = ZLinkSpotId.Require(spotId, nameof(spotId));
        _workers = new(SpotId);
        NodeRid = nodeRid;
        SpotNodeName = spotNodeName;
        ChannelName = channelName;
        DefaultRequestTimeout = defaultRequestTimeout;
        _outbound = outbound;
        _scope = scope;
        _handlerInstances = new ZLinkScopedHandlerInstanceOwner(scope.ServiceProvider);
        try
        {
            EntrySpot = (IZLinkEntrySpot)
                ActivatorUtilities.CreateInstance(_scope.ServiceProvider, entrySpotType, this);
            if (!ReferenceEquals(EntrySpot.Context, this))
                throw new InvalidOperationException(
                    $"Entry SPOT '{entrySpotType.FullName}' must expose the context provided by the runtime."
                );

            _invoker = new ZLinkSpotHandlerInvoker(
                _handlerInstances,
                EntrySpot,
                SpotNodeName,
                _runtime.Registration.Codecs,
                _runtime.Registration.StreamCompressionCodec,
                actorHandlerInstances: _runtime.ResolveActorHandlerInstancesAsync
            );
            _handlerExecutor = new ZLinkEntrySpotHandlerExecutor(_invoker);
            _actorHandlers = new ZLinkSpotActorHandlerRegistry(
                ZLinkSpotActorHandlerSurface.EntrySpot,
                EntrySpot.GetType()
            );
            Handlers = new ZLinkSpotHandlerRegistrySurface(this);
        }
        catch
        {
            _stopSource.Dispose();
            throw;
        }
    }

    public IZLinkEntrySpot EntrySpot { get; }

    public IZLinkRuntimeFailureReporter ErrorSink => _runtime.ErrorSink;

    public string SpotNodeName { get; }

    private bool IsDisposed => Volatile.Read(ref _finalization) is not null;

    // Cancel current operations while Actor terminal barriers still use the gate.
    internal void CancelActiveOperations()
    {
        var cancellation = AwaitStateLane(
            _lane.RunAsync(() =>
                _cancellation ??= ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(
                    static source => source.CancelAsync(),
                    _stopSource
                )
            )
        );
        try
        {
            cancellation.GetAwaiter().GetResult();
        }
        finally
        {
            // Work held by a pause ends with its execution, even when a stop callback failed.
            _serial?.NotifyReadiness();
        }
    }

    internal void RequestStop()
    {
        try
        {
            _serial?.Complete();
        }
        finally
        {
            CancelActiveOperations();
        }
    }

    internal void InitializeRuntimeResources()
    {
        _outboundEndpoint = new ZLinkSpotOutboundEndpoint(this, _outbound, _runtime);
        _dispatcher = new ZLinkSpotActivationDispatcher(
            _runtime,
            _nativeSpot,
            ChannelName,
            SpotId,
            _packets,
            _actorJoins,
            _actors,
            _subscriptions,
            () => _actorHandlers,
            () => _invoker,
            acceptActorJoinWithoutHandler: true
        );
        var errorSink = _runtime.ErrorSink;
        var stopToken = _stopSource.Token;
        _serial = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errorSink, stopToken, _runtime.ExecutionOwner),
            errorSink,
            stopToken,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                !ZLinkObjectExecution.IsHeld(item.ExecutionStatus, stopToken)
        );
        if (_runtime.Services.GetService<ZLinkLocationRuntime>() is { } locations)
            locations.ExecutionOpened += ResumeTimerExecution;
    }

    private void ResumeTimerExecution()
    {
        if (_serial.ApplicationPendingCount != 0)
            _serial.NotifyReadiness();
    }

    public ValueTask DisposeAsync()
    {
        var result = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_finalization is not null)
                    return (Task: _finalization, Completion: (TaskCompletionSource?)null);

                var completion = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                Volatile.Write(ref _finalization, completion.Task);
                return (Task: _finalization, Completion: completion);
            })
        );

        if (result.Completion is not null)
            //  CompleteFinalizationAsync calls cleanup before its first await. It must start
            //  outside this lane, not merely with the execution context flow suppressed.
            using (ExecutionContext.SuppressFlow())
                _ = Task.Run(() => CompleteFinalizationAsync(result.Completion));
        return new ValueTask(result.Task);
    }

    private async Task CompleteFinalizationAsync(TaskCompletionSource completion)
    {
        try
        {
            await FinalizeAsync().ConfigureAwait(false);
            completion.TrySetResult();
        }
        catch (Exception exception)
        {
            completion.TrySetException(exception);
        }
    }

    private async Task FinalizeAsync()
    {
        var failures = new List<Exception>();
        if (_runtime.Services.GetService<ZLinkLocationRuntime>() is { } locations)
            locations.ExecutionOpened -= ResumeTimerExecution;
        Capture(RequestStop);
        await CaptureAsync(_timers.DisposeAsync).ConfigureAwait(false);
        if (_serial is not null)
            await CaptureAsync(_serial.DisposeAsync).ConfigureAwait(false);
        Capture(() => AwaitStateLane(_lane.RunAsync(_stopSource.Dispose)));
        await CaptureAsync(_handlerInstances.DisposeAsync).ConfigureAwait(false);
        await CaptureAsync(_scope.DisposeAsync).ConfigureAwait(false);
        if (failures.Count == 1)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures.Count > 1)
            throw new AggregateException(failures);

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

    public string ChannelName { get; }

    public string MeshName => ChannelName;

    public TimeSpan DefaultRequestTimeout { get; }

    public ZLinkCodecRegistryBuilder Codecs => _runtime.Registration.Codecs;

    TimeProvider IZLinkCurrentSpotActivation.TimeProvider => _runtime.Registration.TimeProvider;

    ZLinkMessageFlowTracer IZLinkCurrentSpotActivation.Flow => _runtime.Flow;

    public IZLinkSpotHandlerRegistry Handlers { get; }

    public IZLinkSpotOutbound Outbound => _outboundEndpoint;

    ZLinkSpotOutboundEndpoint IZLinkCurrentSpotActivation.OutboundEndpoint => _outboundEndpoint;

    // Entry Spots are node-scoped and never cross an owner cutover.
    void IZLinkCurrentSpotActivation.EnsureOperationAllowed() { }

    private readonly ZLinkSpotWorkers _workers;
    public string SpotId { get; }

    public ulong ObjectGeneration => _nativeSpot.LifecycleGeneration;

    public RoutingId NodeRid { get; }

    public ValueTask DestroyActorAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(actor);
        cancellationToken.ThrowIfCancellationRequested();
        return _runtime.DestroyActorAsync(NodeRid, actor, cancellationToken);
    }

    /// <summary>
    /// The running Spot turn that the current call runs in, when it belongs to the Entry Spot of
    /// <paramref name="nodeRid"/>. An Actor handler of that Entry Spot runs outside a Spot turn.
    /// </summary>
    internal static ZLinkSerialTurn? CurrentTurnOf(RoutingId nodeRid) =>
        Current.Value is { } activation && activation.NodeRid == nodeRid
            ? activation.CurrentTurn
            : null;

    /// <summary>
    /// The running turn that holds this Entry Spot's gate in the current call. Current alone does
    /// not say that: an Actor handler has it without the gate, and work that a turn started keeps
    /// it after that turn ended.
    /// </summary>
    private ZLinkSerialTurn? CurrentTurn =>
        ReferenceEquals(Current.Value, this)
        && ZLinkSerialTurn.Current is { Item.Completion.IsCompleted: false } turn
            ? turn
            : null;

    internal void ForgetDiscardedActorMembership(IZLinkActor actor) =>
        _actors.RemoveIfCurrent(actor);

    public IZLinkWorkerCall<TResult> RunCpuWorker<TResult>(Func<CancellationToken, TResult> work)
    {
        ArgumentNullException.ThrowIfNull(work);
        return new ZLinkWorkerCall<TResult>(_runtime.WorkerPool, work, _workers);
    }

    public IZLinkWorkerCall<TResult> RunIoWorker<TResult>(
        Func<CancellationToken, ValueTask<TResult>> work
    )
    {
        ArgumentNullException.ThrowIfNull(work);
        return new ZLinkIoWorkerCall<TResult>(_runtime.WorkerPool, work, _workers);
    }

    public void Configure()
    {
        try
        {
            EntrySpot.Configure();
            _configurationOpen = false;
            _packets.Bind(EntrySpot);
            _subscriptions.Bind(
                EntrySpot,
                _nativeSpot,
                _runtime
                    .Registration.SpotNodes.Values.Where(node => node.SpotNodeName == SpotNodeName)
                    .SelectMany(static node => node.ChannelMemberships)
                    .Select(static membership => membership.ChannelName)
            );
            _actorHandlers.Bind();
        }
        catch (ZLinkConfigurationException failure)
        {
            throw ZLinkSpotActivationFactory.ConfigurationFailure(failure);
        }
    }

    public ValueTask InitializeAsync(CancellationToken cancellationToken)
    {
        return ExecuteAsync(
            static async (activation, ct) =>
            {
                using var flow = ZLinkFlowContext.Enter(
                    null,
                    null,
                    activation._runtime.Flow.CaptureEnabled,
                    ZLinkFlowOrigin.Lifecycle
                );
                await activation.EntrySpot.OnInitializeAsync(ct).ConfigureAwait(false);
            },
            cancellationToken
        );
    }

    internal async ValueTask CloseAsync(
        ZLinkSpotClosingDeadline deadline,
        CancellationToken forceStopToken = default
    )
    {
        await ExecuteLifecycleAsync(
                async (activation, ct) =>
                {
                    using var flow = ZLinkFlowContext.Enter(
                        null,
                        null,
                        activation._runtime.Flow.CaptureEnabled,
                        ZLinkFlowOrigin.Lifecycle
                    );
                    while (activation._workers.HasRunning)
                    {
                        if (ZLinkSerialTurn.Current is { } turn)
                            await turn.YieldFrameworkCallAsync(
                                    _ => new ValueTask(activation._workers.DrainAsync()),
                                    CancellationToken.None
                                )
                                .ConfigureAwait(false);
                        else
                            await activation._workers.DrainAsync().ConfigureAwait(false);
                    }
                    await deadline
                        .RunAsync(
                            activation._runtime.Registration.TimeProvider,
                            signal =>
                                ZLinkSpotClosingInvocation.InvokeAsync(
                                    activation.EntrySpot.OnClosingAsync,
                                    ZLinkSpotCloseReason.HostShutdown,
                                    deadline.WallTime,
                                    signal
                                )
                        )
                        .ConfigureAwait(false);
                },
                CancellationToken.None,
                ZLinkSpotClosingInvocation.PrepareWorkItem
            )
            .ConfigureAwait(false);
    }

    public bool TryResolveActorPacket(
        Type actorType,
        ZlinkStreamHeader header,
        out ZLinkSpotActorPacketDescriptor? descriptor
    )
    {
        return _actorHandlers.TryResolve(actorType, header, out descriptor);
    }

    public bool TryResolveActorJoined(
        Type actorType,
        out ZLinkSpotActorLifecycleDescriptor? descriptor
    )
    {
        return _actorHandlers.TryResolveJoined(actorType, out descriptor);
    }

    public bool TryResolveActorCreated(
        Type actorType,
        out ZLinkSpotActorLifecycleDescriptor? descriptor
    )
    {
        return _actorHandlers.TryResolveCreated(actorType, out descriptor);
    }

    public bool TryResolveActorLeft(
        Type actorType,
        out ZLinkSpotActorLifecycleDescriptor? descriptor
    )
    {
        return _actorHandlers.TryResolveLeft(actorType, out descriptor);
    }

    public bool TryResolveActorDisconnected(
        Type actorType,
        out ZLinkSpotActorLifecycleDescriptor? descriptor
    )
    {
        return _actorHandlers.TryResolveDisconnected(actorType, out descriptor);
    }

    public async ValueTask InvokeActorPacketAsync(
        ZLinkSpotActorPacketDescriptor descriptor,
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Message body,
        CancellationToken cancellationToken
    )
    {
        await ExecuteActorPacketAsync(
                static (activation, state, ct) =>
                    activation._handlerExecutor.InvokeActorPacketAsync(
                        state.Descriptor,
                        state.Actor,
                        state.Header,
                        state.Body,
                        ct
                    ),
                (Descriptor: descriptor, Actor: actor, Header: header, Body: body),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask<ZLinkActorReply> InvokeActorPacketForReplyAsync(
        ZLinkSpotActorPacketDescriptor descriptor,
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Message body,
        CancellationToken cancellationToken
    )
    {
        var call = new ActorPacketReplyCallState(descriptor, actor, header, body);
        await ExecuteActorPacketAsync(
                static async (activation, state, ct) =>
                {
                    state.Reply = await activation
                        ._handlerExecutor.InvokeActorPacketForReplyAsync(
                            state.Descriptor,
                            state.Actor,
                            state.Header,
                            state.Body,
                            ct
                        )
                        .ConfigureAwait(false);
                },
                call,
                cancellationToken
            )
            .ConfigureAwait(false);

        return call.Reply
            ?? throw new InvalidOperationException(
                $"Entry Spot actor packet reply for '{descriptor.MessageName}' was null."
            );
    }

    internal void SubmitActorLeft(IZLinkActor actor) => SubmitActorLeft(actor, migrated: false);

    internal void SubmitMigratedActorLeft(IZLinkActor actor) =>
        SubmitActorLeft(actor, migrated: true);

    private void SubmitActorLeft(IZLinkActor actor, bool migrated)
    {
        if (!TryResolveActorLeft(actor.GetType(), out var descriptor) || descriptor is null)
            return;
        var admission = QueueSerialized(
            (activation, ct) =>
                migrated
                    ? activation._invoker.InvokeActorLifecycleAsync(
                        descriptor,
                        actor,
                        request: null,
                        ct,
                        useSpotScope: true
                    )
                    : activation.InvokeActorLifecycleAsync(descriptor, actor, request: null, ct)
        );
        if (admission == ZLinkSerialPostAdmission.Closed)
            ErrorSink.ReportRuntimeTaskException(
                nameof(SubmitActorLeft),
                new ZLinkFrameworkException(
                    ZLinkAcceptedWorkAdmission.Closed.ErrorKind(),
                    "The Entry Spot source leave notification queue closed before admission."
                )
            );
    }

    /// <summary>Runs OnJoinedActor of a committed move as one item of this Spot.</summary>
    public async ValueTask InvokeActorJoinedAsync(
        ZLinkSpotActorLifecycleDescriptor descriptor,
        IZLinkActor actor,
        ZLinkDispatchErrorSurface surface,
        CancellationToken stopToken
    )
    {
        var actorState = _runtime.GetOrCreateActorState(actor.Context.ActorId);
        await ExecuteAsync(
                static async (activation, state, ct) =>
                {
                    using var flow = ZLinkFlowContext.Enter(
                        null,
                        null,
                        activation._runtime.Flow.CaptureEnabled,
                        ZLinkFlowOrigin.Lifecycle
                    );
                    await activation
                        ._runtime.NotifyCommittedJoinAsync(
                            state.Actor,
                            activation.SpotId,
                            state.Surface,
                            token =>
                                InvokeActorLifecycleOnOwnedTurnAsync(
                                    activation,
                                    state.ActorState,
                                    state.ActorTurn,
                                    state.Descriptor,
                                    state.Actor,
                                    request: null,
                                    token
                                ),
                            ct
                        )
                        .ConfigureAwait(false);
                },
                (
                    Descriptor: descriptor,
                    Actor: actor,
                    Surface: surface,
                    ActorState: actorState,
                    // The Spot queue does not carry the caller's context.
                    ActorTurn: actorState.CurrentDispatch
                ),
                stopToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask InvokeActorLifecycleAsync(
        ZLinkSpotActorLifecycleDescriptor descriptor,
        IZLinkActor actor,
        ZLinkMessage? request,
        CancellationToken cancellationToken
    )
    {
        var actorState = _runtime.GetOrCreateActorState(actor.Context.ActorId);
        await ExecuteAsync(
                static async (activation, state, ct) =>
                {
                    using var flow = ZLinkFlowContext.Enter(
                        null,
                        null,
                        activation._runtime.Flow.CaptureEnabled,
                        ZLinkFlowOrigin.Lifecycle
                    );
                    await InvokeActorLifecycleOnOwnedTurnAsync(
                            activation,
                            state.ActorState,
                            state.ActorTurn,
                            state.Descriptor,
                            state.Actor,
                            state.Request,
                            ct
                        )
                        .ConfigureAwait(false);
                },
                (
                    Descriptor: descriptor,
                    Actor: actor,
                    Request: request,
                    ActorState: actorState,
                    // The Spot queue does not carry the caller's context.
                    ActorTurn: actorState.CurrentDispatch
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private static async ValueTask InvokeActorLifecycleOnOwnedTurnAsync(
        ZLinkEntrySpotActivation activation,
        ZLinkActorRuntimeState actorState,
        ZLinkActorRuntimeState.DispatchOwnership? actorTurn,
        ZLinkSpotActorLifecycleDescriptor descriptor,
        IZLinkActor actor,
        ZLinkMessage? request,
        CancellationToken cancellationToken
    )
    {
        using var dispatch = actorState.EnterDeferredJoinExecution(actorTurn);
        await activation
            ._invoker.InvokeActorLifecycleAsync(descriptor, actor, request, cancellationToken)
            .ConfigureAwait(false);
    }

    public async ValueTask<ZLinkActorCreateResponse> InvokeActorCreateAsync(
        ZLinkSpotActorLifecycleDescriptor descriptor,
        IZLinkActor actor,
        ZLinkMessage request,
        CancellationToken cancellationToken,
        bool durableCreation
    )
    {
        var call = new ActorCreateCallState(descriptor, actor, request, durableCreation);
        await ExecuteAsync(
                static async (activation, state, ct) =>
                {
                    using var flow = ZLinkFlowContext.Enter(
                        null,
                        null,
                        activation._runtime.Flow.CaptureEnabled,
                        ZLinkFlowOrigin.Lifecycle
                    );
                    try
                    {
                        state.Response = await activation
                            ._invoker.InvokeActorCreateAsync(
                                state.Descriptor,
                                state.Actor,
                                state.Request,
                                ct
                            )
                            .ConfigureAwait(false);
                        if (state.DurableCreation)
                            // A reply that cannot be encoded is a failure of this callback.
                            state.Response = state.Response with
                            {
                                Reply = state.Response.Reply?.Snapshot(
                                    activation._runtime.Registration.Codecs
                                ),
                            };
                    }
                    catch (Exception cause)
                        when (state.DurableCreation && !ct.IsCancellationRequested)
                    {
                        throw new ZLinkCreationApplicationException(cause);
                    }
                },
                call,
                cancellationToken
            )
            .ConfigureAwait(false);
        return call.Response;
    }

    public async ValueTask InvokeActorDisconnectedAsync(
        ZLinkSpotActorLifecycleDescriptor descriptor,
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        await ExecuteAsync(
                static async (activation, state, ct) =>
                {
                    using var flow = ZLinkFlowContext.Enter(
                        null,
                        null,
                        activation._runtime.Flow.CaptureEnabled,
                        ZLinkFlowOrigin.Lifecycle
                    );
                    await activation
                        ._invoker.InvokeActorLifecycleAsync(state.Descriptor, state.Actor, ct)
                        .ConfigureAwait(false);
                },
                (Descriptor: descriptor, Actor: actor),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private sealed class ActorPacketReplyCallState(
        ZLinkSpotActorPacketDescriptor descriptor,
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Message body
    )
    {
        public ZLinkSpotActorPacketDescriptor Descriptor { get; } = descriptor;

        public IZLinkActor Actor { get; } = actor;

        public ZlinkStreamHeader Header { get; } = header;

        public Message Body { get; } = body;

        public ZLinkActorReply? Reply { get; set; }
    }

    private sealed class ActorCreateCallState(
        ZLinkSpotActorLifecycleDescriptor descriptor,
        IZLinkActor actor,
        ZLinkMessage request,
        bool durableCreation
    )
    {
        public ZLinkSpotActorLifecycleDescriptor Descriptor { get; } = descriptor;
        public IZLinkActor Actor { get; } = actor;
        public ZLinkMessage Request { get; } = request;
        public bool DurableCreation { get; } = durableCreation;
        public ZLinkActorCreateResponse Response { get; set; } = ZLinkActorCreateResponse.Accept();
    }
}
