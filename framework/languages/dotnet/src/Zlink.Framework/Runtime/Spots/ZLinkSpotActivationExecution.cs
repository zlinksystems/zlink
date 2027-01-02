using System.Diagnostics;
using System.Numerics;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Timers;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Spots;

// CapturedMembers are the member Actors whose handoff capture this seal
// started; an abort of the seal returns their held frames to the source.
internal sealed record ZLinkSpotRelocationSeal(
    ZLinkSpotExecutionRelocationSeal QueueSeal,
    IReadOnlyList<ZLinkRelocationLogicalTimer> LogicalTimers,
    IReadOnlyList<ZLinkActorRuntimeState> CapturedMembers
);

internal sealed record ZLinkSpotRelocationApplicationState(
    ReadOnlyMemory<byte> SpotState,
    IReadOnlyDictionary<ZLinkActorId, ReadOnlyMemory<byte>> ActorStates
);

internal abstract partial class ZLinkSpotActivation
{
    private const int MaxConcurrentRelocationAdapterCallbacks = 8;
    private readonly Queue<PendingMessageFollowRoute> _messageFollowPending = new();
    private ZLinkSpotMessageFollow? _messageFollow;
    private long _messageFollowPendingBytes;
    private bool _holdIngressForMessageFollow;
    private RelocationReadySealRequest? _relocationReadyRequest;
    private bool _relocationReadyCompletionPending;

    internal object RuntimeExecutionOwner => _runtime.ExecutionOwner;

    public CancellationToken StopToken => _stopSource.Token;

    internal void CancelActiveOperations()
    {
        // The activation lane owns cancellation and source disposal. Callbacks
        // finish outside the lane so they can use activation state themselves.
        var cancellation = AwaitStateLane(
            _lane.RunAsync(() =>
                _stopSource.IsCancellationRequested ? null : _stopSource.CancelAsync()
            )
        );
        if (cancellation is null)
            return;
        try
        {
            cancellation.GetAwaiter().GetResult();
        }
        finally
        {
            // Work held by a pause ends with its execution, before Close joins it.
            _serial.ScheduleCancelledWork();
        }
    }

    internal void RequestStop()
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                // Once finalization starts it owns stopping and joining the executor.
                if (_finalization is null)
                    _serial.RequestStop();
            })
        );
        CancelActiveOperations();
    }

    public ValueTask DisposeAsync() =>
        StartFinalization(AwaitStateLane(_lane.RunAsync(BeginFinalizationOnLane)), null);

    internal async ValueTask DiscardLocationExecutionAsync(
        Func<ValueTask> discardMembers,
        CancellationToken generationShutdown = default
    )
    {
        FenceLocationExecution();
        var state = await _lane.RunAsync(BeginFinalizationOnLane).ConfigureAwait(false);
        await StartFinalization(state, discardMembers, generationShutdown).ConfigureAwait(false);
    }

    private (Task, TaskCompletionSource?) BeginFinalizationOnLane()
    {
        if (_finalization is not null)
            return (_finalization, null);

        Interlocked.CompareExchange(
            ref _disposed,
            (int)ZLinkObjectExecutionStatus.Stopped,
            (int)ZLinkObjectExecutionStatus.Allowed
        );
        // Finalization resolves source-leave waiters. Detached relocation cleanup
        // can still own the terminal callback while the shell is valid.
        CompleteUnsuccessfulPerActorRelocationClosing();
        if (_serial.IsPreparing)
            _ = _serial.FinishActivationPreparation();
        var completion = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        _finalization = completion.Task;
        return (_finalization, completion);
    }

    private ValueTask StartFinalization(
        (Task, TaskCompletionSource?) state,
        Func<ValueTask>? discardMembers,
        CancellationToken generationShutdown = default
    )
    {
        if (state.Item2 is not null)
        {
            _ = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
                Task.Run(() =>
                    CompleteFinalizationAsync(state.Item2, discardMembers, generationShutdown)
                )
            );
        }
        return new ValueTask(state.Item1);
    }

    // Local activation resources (message follow routes, timers, outbound,
    // native Spot, handler instances, handler scope) are released one by one,
    // in this order, and each at most once. Close step 3 runs the release inside
    // its lifecycle item; finalization runs it when no Close did. A release that
    // failed is not complete: finalization retries it and skips the ones
    // already released (spec §7 step 3).
    internal Task<AggregateException?> ReleaseLocalResourcesAsync() =>
        ReleaseLocalResourcesSerializedAsync(AllLocalResourcesMask);

    internal async ValueTask DetachNativeSpotForDiscardAsync()
    {
        if (
            await ReleaseLocalResourcesSerializedAsync(1 << (int)LocalResourceKind.NativeSpot)
                .ConfigureAwait(false) is
            { } failure
        )
            throw failure;
    }

    private async Task<AggregateException?> ReleaseLocalResourcesSerializedAsync(int targetMask)
    {
        var release = await _lane
            .RunAsync(() =>
            {
                using (ExecutionContext.SuppressFlow())
                    return _localResourceRelease = _localResourceRelease
                        .ContinueWith(
                            _ => ReleaseRemainingLocalResourcesAsync(targetMask),
                            CancellationToken.None,
                            TaskContinuationOptions.None,
                            TaskScheduler.Default
                        )
                        .Unwrap();
            })
            .ConfigureAwait(false);
        return await release.ConfigureAwait(false);
    }

    private enum LocalResourceKind
    {
        FollowRoutesAndSubscriptions = 0,
        Timers = 1,
        Outbound = 2,
        NativeSpot = 3,
        HandlerInstances = 4,
        Scope = 5,
    }

    // Releases not yet completed; runs serialized by _localResourceRelease.
    internal int PendingLocalResourceReleases =>
        LocalResourceCount
        - BitOperations.PopCount((uint)Volatile.Read(ref _releasedLocalResources));

    internal bool IsNativeSpotReleased =>
        (Volatile.Read(ref _releasedLocalResources) & (1 << (int)LocalResourceKind.NativeSpot))
        != 0;

    private const int LocalResourceCount = 6;
    private const int AllLocalResourcesMask = (1 << LocalResourceCount) - 1;

    private async Task<AggregateException?> ReleaseRemainingLocalResourcesAsync(int targetMask)
    {
        (LocalResourceKind Kind, Func<ValueTask> Release)[] releases =
        [
            (
                LocalResourceKind.FollowRoutesAndSubscriptions,
                async () =>
                {
                    await DisposePendingMessageFollowRoutesAsync().ConfigureAwait(false);
                    await _dispatcher
                        .DiscardSubscriptionsAsync(CancellationToken.None)
                        .ConfigureAwait(false);
                }
            ),
            (LocalResourceKind.Timers, _timers.DisposeAsync),
            (LocalResourceKind.Outbound, _outbound.DisposeAsync),
            (LocalResourceKind.NativeSpot, NativeSpot.DisposeAsync),
            (LocalResourceKind.HandlerInstances, _handlerInstances.DisposeAsync),
            (LocalResourceKind.Scope, _scope.DisposeAsync),
        ];
        List<Exception>? failures = null;
        for (var index = 0; index < releases.Length; index++)
        {
            var (kind, release) = releases[index];
            var released = 1 << (int)kind;
            if ((targetMask & released) == 0)
                continue;
            if ((Volatile.Read(ref _releasedLocalResources) & released) != 0)
                continue;
            try
            {
                await release().ConfigureAwait(false);
                Volatile.Write(ref _releasedLocalResources, _releasedLocalResources | released);
            }
            catch (Exception exception)
            {
                (failures ??= []).Add(exception);
            }
        }
        return failures is null ? null : new AggregateException(failures);
    }

    private async Task CompleteFinalizationAsync(
        TaskCompletionSource completion,
        Func<ValueTask>? discardedMembers,
        CancellationToken generationShutdown
    )
    {
        try
        {
            await FinalizeAsync(discardedMembers, generationShutdown).ConfigureAwait(false);
            completion.TrySetResult();
        }
        catch (Exception exception)
        {
            completion.TrySetException(exception);
        }
    }

    private async Task FinalizeAsync(
        Func<ValueTask>? discardedMembers,
        CancellationToken generationShutdown
    )
    {
        var failures = new List<Exception>();
        Capture(CancelActiveOperations);
        await CaptureAsync(async () =>
            {
                var publication = await _lane
                    .RunAsync(() => _membershipPublication)
                    .ConfigureAwait(false);
                await publication.ConfigureAwait(false);
            })
            .ConfigureAwait(false);
        // Until dispatch attaches, the pump owns the queue through unregistration.
        if (Volatile.Read(ref _nativeDispatchAttached) != 0)
            await CaptureAsync(() => DrainFinalizingNativeRoutesAsync(generationShutdown))
                .ConfigureAwait(false);
        // Closing callbacks have finished with membership intact. Actor terminal
        // barriers still need this parent's gate before its executor can end.
        await CaptureAsync(() =>
                discardedMembers?.Invoke() ?? _runtime.InvalidateSpotActorRuntimeAsync(this)
            )
            .ConfigureAwait(false);
        Capture(_serial.RequestStop);
        await CaptureAsync(_serial.DisposeAsync).ConfigureAwait(false);
        if (await ReleaseLocalResourcesAsync().ConfigureAwait(false) is { } releaseFailure)
            failures.AddRange(releaseFailure.InnerExceptions);
        await CaptureAsync(() => _lane.RunAsync(_stopSource.Dispose)).ConfigureAwait(false);
        _spot = null;
        _handlerInvoker = null;
        ThrowFailures(failures);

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

    private static void ThrowFailures(IReadOnlyList<Exception> failures)
    {
        if (failures.Count == 1)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures.Count > 1)
            throw new AggregateException(failures);
    }

    public ValueTask<IZLinkTimer> AddTimer<THandler>(
        string name,
        TimeSpan period,
        ZLinkTimerOptions? options = null,
        CancellationToken cancellationToken = default
    )
        where THandler : class
    {
        EnsureContextOperationAllowed();
        _handlerInstances.Prepare(typeof(THandler));
        return _timers.AddAsync(
            name,
            period,
            options,
            typeof(THandler),
            Spot.GetType(),
            StopToken,
            DispatchTimerAsync,
            PublishTimerFailureAsync,
            cancellationToken
        );
    }

    public IZLinkWorkerCall<TResult> RunCpuWorker<TResult>(Func<CancellationToken, TResult> work)
    {
        EnsureContextOperationAllowed();
        ArgumentNullException.ThrowIfNull(work);
        return new ZLinkWorkerCall<TResult>(_runtime.WorkerPool, work, _workers);
    }

    public IZLinkWorkerCall<TResult> RunIoWorker<TResult>(
        Func<CancellationToken, ValueTask<TResult>> work
    )
    {
        EnsureContextOperationAllowed();
        ArgumentNullException.ThrowIfNull(work);
        return new ZLinkIoWorkerCall<TResult>(_runtime.WorkerPool, work, _workers);
    }

    internal async Task<ZLinkSpotRelocationSeal?> WaitForRelocationReadyTurnAsync(
        CancellationToken cancellationToken
    )
    {
        if (RelocationCoordinationMode != ZLinkSpotRelocationCoordinationMode.ApplicationSignaled)
            throw new InvalidOperationException(
                "Only ApplicationSignaled readiness waits for an application turn."
            );

        while (true)
        {
            var decision = GetRelocationDecision();
            if (decision.Eligibility == ZLinkRelocationEligibility.Skip)
                return null;
            if (decision.Eligibility == ZLinkRelocationEligibility.PendingClosing)
            {
                await decision.PendingClosing!.WaitAsync(cancellationToken).ConfigureAwait(false);
                continue;
            }

            var signal = AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (_relocationReadyRequest is not null)
                        throw new InvalidOperationException(
                            "A relocation-ready turn is already pending."
                        );
                    if (GetRelocationDecision().Eligibility != ZLinkRelocationEligibility.Move)
                        return (Task<ZLinkSpotRelocationSeal?>?)null;
                    _relocationReadyRequest = new RelocationReadySealRequest(cancellationToken);
                    return _relocationReadyRequest.Completion.Task;
                })
            );
            if (signal is null)
                continue;
            return await signal.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    internal void CompleteRelocationReadyTurn()
    {
        var pending = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var pending = _relocationReadyRequest;
                if (pending is not null)
                {
                    _relocationReadyCompletionPending = true;
                    _relocationReadyRequest = null;
                }
                return pending;
            })
        );

        if (pending is not null)
        {
            var seal = SealRelocationForRetireAsync(
                    allowActorClaims: false,
                    pending.CancellationToken
                )
                .AsTask();
            _ = CompleteRelocationReadySealAsync(pending, seal);
            return;
        }

        _ = QueueApplicationSerializedNext(
            static (activation, ct) =>
                activation.InvokeRelocationReadyCompletedAsync(
                    ZLinkSpotRelocationReadyOutcome.Continued,
                    ct
                ),
            countAsRequest: false
        );
    }

    private async Task CompleteRelocationReadySealAsync(
        RelocationReadySealRequest request,
        Task<ZLinkSpotRelocationSeal?> seal
    )
    {
        try
        {
            var result = await seal.ConfigureAwait(false);
            if (result is null)
                await _lane
                    .RunAsync(() => _relocationReadyCompletionPending = false)
                    .ConfigureAwait(false);
            request.Completion.TrySetResult(result);
        }
        catch (OperationCanceledException) when (request.CancellationToken.IsCancellationRequested)
        {
            request.Completion.TrySetCanceled(request.CancellationToken);
        }
        catch (Exception exception)
        {
            request.Completion.TrySetException(exception);
        }
    }

    internal async ValueTask CompleteRelocationReadyBeforeAbortAsync(
        ZLinkSpotRelocationSeal admissionSeal,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(admissionSeal);
        if (
            !await _lane
                .RunAsync(() =>
                {
                    if (!_relocationReadyCompletionPending)
                        return false;
                    _relocationReadyCompletionPending = false;
                    return true;
                })
                .ConfigureAwait(false)
        )
            return;
        await _serial
            .ExecuteSealedRelocationAsync(
                admissionSeal.QueueSeal,
                static (activation, ct) =>
                    activation.InvokeRelocationReadyCompletedAsync(
                        ZLinkSpotRelocationReadyOutcome.Continued,
                        ct
                    ),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask InvokeTargetRelocationReadyCompletedAsync(
        ZLinkSpotRelocationSeal admissionSeal,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(admissionSeal);
        if (RelocationCoordinationMode != ZLinkSpotRelocationCoordinationMode.ApplicationSignaled)
            return;
        await _serial
            .ExecuteSealedRelocationAsync(
                admissionSeal.QueueSeal,
                static (activation, ct) =>
                    activation.InvokeRelocationReadyCompletedAsync(
                        ZLinkSpotRelocationReadyOutcome.Relocated,
                        ct
                    ),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ValueTask InitializeRelocatedSpotAsync(
        ZLinkSpotRelocationSeal admissionSeal,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(admissionSeal);
        // The committed target owns the restored state and the accepted work (§4.6).
        return _serial.ExecuteSealedRelocationAsync(
            admissionSeal.QueueSeal,
            static async (activation, ct) =>
            {
                activation._timers.BeginRelocatedInitialization();
                try
                {
                    if (activation is ZLinkInstanceSpotActivation)
                        await activation.InstanceSpot.OnInitializeAsync(ct).ConfigureAwait(false);
                    else
                        await activation.UserSpot.OnInitializeAsync(ct).ConfigureAwait(false);
                }
                catch (Exception error)
                    when (error is not OperationCanceledException
                        || !activation._runtime.ForceStopToken.IsCancellationRequested
                    )
                {
                    activation.ErrorSink.ReportRuntimeTaskException("spot-on-initialize", error);
                }
                finally
                {
                    activation._timers.EndRelocatedInitialization();
                }
            },
            cancellationToken
        );
    }

    internal void CancelRelocationReadyWait()
    {
        RelocationReadySealRequest? pending = null;
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                pending = _relocationReadyRequest;
                _relocationReadyRequest = null;
                _relocationReadyCompletionPending = false;
            })
        );
        pending?.Completion.TrySetResult(null);
    }

    private ValueTask InvokeRelocationReadyCompletedAsync(
        ZLinkSpotRelocationReadyOutcome outcome,
        CancellationToken cancellationToken
    ) =>
        UserSpot.OnRelocationReadyCompletedAsync(
            new ZLinkSpotRelocationReadyCompletion(outcome),
            cancellationToken
        );

    private sealed class RelocationReadySealRequest(CancellationToken cancellationToken)
    {
        internal CancellationToken CancellationToken { get; } = cancellationToken;

        internal TaskCompletionSource<ZLinkSpotRelocationSeal> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    protected ValueTask<bool> CloseFromContextAsync(CancellationToken cancellationToken)
    {
        EnsureContextOperationAllowed();
        if (_serial.IsCurrentLifecycleTurn)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "A Spot cannot close itself from its lifecycle callback."
            );
        if (_serial.IsLifecycleHeld)
            return ZLinkCompletionDispatcher.DeliverLifecycle(
                _runtime.CloseCurrentSpotAsync(this, cancellationToken)
            );
        if (ZLinkApplicationExecutionContext.Current is null || ZLinkSerialTurn.Current is null)
            throw new InvalidOperationException(
                "Spot context Close requires a handler or timer turn."
            );
        return ZLinkCompletionDispatcher.DeliverLifecycle(
            _runtime.CloseCurrentSpotAsync(this, cancellationToken)
        );
    }

    internal Task<T>? PostLifecycleOperation<T>(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask<T>> operation
    ) => _serial.PostLifecycleOperation(operation);

    internal void AttachNativeDispatch()
    {
        if (Interlocked.CompareExchange(ref _nativeDispatchAttached, 1, 0) != 0)
            return;

        RegisterWithoutSynchronizationContext(() =>
        {
            Func<ZLinkSpotActorFrameBatch, ZLinkInboundOperationAdmission, bool> queueActorFrames =
                TryQueueActorFrames;
            ZLinkSpotNativeDispatchRouter.Attach(
                NativeSpot,
                async receivedMessages =>
                {
                    if (receivedMessages.Count == 0)
                    {
                        await DrainNativeRoutesAsync().ConfigureAwait(false);
                        return;
                    }

                    foreach (var received in receivedMessages)
                        await AdmitNativeRouteAsync(received).ConfigureAwait(false);
                },
                drain => drain?.Invoke(),
                () =>
                    QueueApplicationSerializedAsync(
                        static (activation, ct) => activation.DispatchSubscriptionsAsync(ct),
                        countAsRequest: false,
                        () =>
                            QueueNativeControl(
                                static (activation, ct) =>
                                    activation._dispatcher.DiscardSubscriptionsAsync(ct)
                            )
                    ),
                () =>
                    QueueNativeControl(
                        static (activation, ct) => activation.DispatchActorJoinDrainTurnAsync(ct)
                    ),
                () =>
                    QueueNativeControl(
                        static (activation, ct) => activation.DispatchActorLifecycleDrainAsync(ct)
                    ),
                (origin, actorParts, payloadOwner) =>
                {
                    var dispatchable = ZLinkActorHandoffIngress.CaptureMovingFrames(
                        origin,
                        _runtime,
                        MeshName,
                        actorParts,
                        payloadOwner
                    );
                    _dispatcher.AdmitActorFrames(dispatchable, queueActorFrames);
                }
            );

            return 0;
        });
    }

    // Native routes are dequeued inside one ingress turn, so their FIFO order is
    // the queue order. The turn awaits the runtime inbound admission instead of
    // blocking the dispatch worker that raised the event.
    private ValueTask DrainNativeRoutesAsync() =>
        _serial.RunIngressAsync(AdmitPendingNativeRoutesOnLaneAsync);

    private ValueTask DrainFinalizingNativeRoutesAsync(CancellationToken generationShutdown) =>
        _serial.RunIngressAsync(() =>
        {
            if (!generationShutdown.IsCancellationRequested)
                return AdmitPendingNativeRoutesOnLaneAsync();

            // After the generation stops, the peer observes the transport closing.
            while (NativeSpot.RecvRoute(RecvFlags.DontWait) is { } received)
                received.Dispose();
            return ValueTask.CompletedTask;
        });

    private async ValueTask AdmitPendingNativeRoutesOnLaneAsync()
    {
        while (NativeSpot.RecvRoute(RecvFlags.DontWait) is { } received)
            await AdmitNativeRouteOnLaneAsync(received).ConfigureAwait(false);
    }

    private ValueTask AdmitNativeRouteAsync(ZLinkBackendRouteReceived received) =>
        _serial.RunIngressAsync(() => AdmitNativeRouteOnLaneAsync(received));

    private async ValueTask AdmitNativeRouteOnLaneAsync(ZLinkBackendRouteReceived received)
    {
        if (
            !ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
                RequiresApplicationQueueOnLane(received)
            )
        )
            return;
        // The dispatch pump recorded the source owner values when this owner accepted the route.
        var requestSource = received.RequestSource;
        if (
            received.SourceNodeRid is { } sourceNodeRid
            && ZLinkRequestSourceFenceResolver.LacksRecordedSource(_runtime, requestSource)
        )
        {
            _dispatcher.RejectApplicationRouteForFailure(
                received,
                RuntimeSpotId,
                ChannelName,
                ZLinkRequestSourceFenceResolver.Unavailable(sourceNodeRid),
                _runtime.Flow.CaptureEnabled
            );
            return;
        }
        var operationAdmission = (
            await _runtime.TryAdmitInboundOperationAsync(received.CanReply).ConfigureAwait(false)
        ).EnterInbound();
        ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
            QueueApplicationRouteSerialized(received, operationAdmission, requestSource)
        );
    }

    // Returns false when the route was handled without the application queue.
    private bool RequiresApplicationQueueOnLane(ZLinkBackendRouteReceived received)
    {
        if (ZLinkSpotActivationDispatcher.IsInfrastructureRoute(received))
        {
            // Infrastructure routes can wait for provider I/O and remote
            // lifecycle callbacks. Keep that wait off the native route drain
            // so a slow handoff cannot delay the next admission or commit.
            if (
                !_serial.TryRunDetached(
                    "user-spot-infrastructure-route",
                    ct => _dispatcher.DispatchRouteAsync(received, ct)
                )
            )
                received.Dispose();
            return false;
        }

        switch (TryMessageFollow(received))
        {
            case ZLinkSpotMessageFollowResult.Followed:
                return false;
            case ZLinkSpotMessageFollowResult.StaleRejected:
                ZLinkSpotActivationDispatcher.RejectApplicationRouteForStaleMessageFollow(
                    received,
                    ChannelName,
                    _runtime
                );
                return false;
            case ZLinkSpotMessageFollowResult.Full:
                ZLinkSpotActivationDispatcher.RejectApplicationRouteForRelocation(
                    received,
                    ChannelName,
                    _runtime
                );
                return false;
            case ZLinkSpotMessageFollowResult.NotApplicable:
                return !RejectNonIntentClosing(received, received.InstanceIntent);
            default:
                throw new InvalidOperationException("Unknown Spot Message Follow result.");
        }
    }

    public async ValueTask<ZLinkSpotCreateResponse> InitializeAsync(
        ZLinkMessage request,
        CancellationToken cancellationToken,
        bool durableCreation
    )
    {
        var create = new SpotCreateCallState(request, durableCreation);
        await _serial.ExecuteApplicationCallbackAsync(
            static async (activation, state, ct) =>
            {
                try
                {
                    state.Response = await activation.UserSpot.OnCreateAsync(state.Request, ct);
                    if (state.DurableCreation)
                        // A reply that cannot be encoded is a failure of this callback.
                        state.Response = state.Response with
                        {
                            Reply = state.Response.Reply?.Snapshot(
                                activation._runtime.Registration.Codecs
                            ),
                        };
                    if (!state.Response.Accepted)
                        return;

                    await activation.UserSpot.OnInitializeAsync(ct);
                }
                catch (Exception cause) when (state.DurableCreation && !ct.IsCancellationRequested)
                {
                    throw new ZLinkCreationApplicationException(cause);
                }
            },
            create,
            cancellationToken
        );
        return create.Response;
    }

    protected ValueTask InitializeInstanceCoreAsync(CancellationToken cancellationToken)
    {
        return _serial.ExecuteApplicationCallbackAsync(
            static async (activation, state, ct) =>
            {
                activation._timers.BeginRelocatedInitialization();
                try
                {
                    await state.OnInitializeAsync(ct).ConfigureAwait(false);
                }
                finally
                {
                    activation._timers.EndRelocatedInitialization();
                }
            },
            InstanceSpot,
            cancellationToken
        );
    }

    internal async ValueTask<InstanceSpotActivationTerminal> DispatchDurableActivationAsync(
        MeshOperationId operationId,
        RoutingId sourceNodeRid,
        string sourceSpotId,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        Pb.MetadataFrame? metadata,
        bool request,
        CancellationToken cancellationToken,
        InstanceSpotActivationOperation originalOperation
    )
    {
        var terminal = await AdmitDurableActivationAsync(
                operationId,
                sourceNodeRid,
                sourceSpotId,
                requestSource,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                payload,
                metadata,
                request,
                cancellationToken,
                originalOperation
            )
            .ConfigureAwait(false);
        return await terminal.ConfigureAwait(false);
    }

    internal async ValueTask<Task<InstanceSpotActivationTerminal>> AdmitDurableActivationAsync(
        MeshOperationId operationId,
        RoutingId sourceNodeRid,
        string sourceSpotId,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        Pb.MetadataFrame? metadata,
        bool request,
        CancellationToken cancellationToken,
        InstanceSpotActivationOperation originalOperation
    )
    {
        if (
            operationId == default
            || targetNodeGeneration == 0
            || authorityOwnerGeneration == 0
            || ownerLeaseGeneration == 0
        )
            throw new ArgumentOutOfRangeException(
                nameof(operationId),
                "Durable Instance Spot dispatch requires an exact operation and authority fence."
            );
        if (
            requestSource.NodeRid != sourceNodeRid
            || requestSource.NodeGeneration == 0
            || string.IsNullOrWhiteSpace(requestSource.OwnerId)
            || requestSource.LeaseGeneration == 0
        )
            throw new ArgumentException(
                "The durable Instance Spot request-source fence does not match its source node.",
                nameof(requestSource)
            );
        var completion = new TaskCompletionSource<InstanceSpotActivationTerminal>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Func<IReadOnlyList<Message>, SubmitResult>? replyCallback = null;
        if (request)
            replyCallback = reply =>
            {
                completion.TrySetResult(
                    new InstanceSpotActivationTerminal(
                        RequestResult.Ok,
                        Pb.FrameworkErrorCode.Unspecified,
                        reply.Select(static item => (ReadOnlyMemory<byte>)item.ToArray()).ToArray()
                    )
                );
                return SubmitResult.Ok;
            };
        // The permit of the receive ended when the activation began. This host still holds
        // the message, so the job counts again without waiting (spec 04 §3).
        var job = _runtime.ApplicationJobQueue?.CountHeld(
            sourceNodeRid == NodeRid
                ? ZLinkApplicationJobOrigin.Local
                : ZLinkApplicationJobOrigin.Remote,
            payload.Sum(static part => (long)part.Length)
        );
        Message[]? parts = null;
        ZLinkBackendRouteReceived received;
        try
        {
            parts = ZLinkRawRouterServicePort.CreateMessages(payload);
            received = new ZLinkBackendRouteReceived(
                parts,
                sourceNodeRid,
                sourceSpotId,
                request ? originalOperation.ReplyRouteId : null,
                replyCallback,
                wireMetadata: metadata,
                operationId: operationId,
                targetNodeGeneration: targetNodeGeneration,
                authorityOwnerGeneration: authorityOwnerGeneration,
                ownerLeaseGeneration: ownerLeaseGeneration,
                sourceNodeGeneration: requestSource.NodeGeneration,
                requestSource: requestSource,
                deadlineUnixMs: request ? originalOperation.DeadlineUnixMs : 0,
                payloadOwner: job is null
                    ? null
                    : new ZLinkApplicationJobQueueRecordOwner(null, job)
            );
        }
        catch
        {
            job?.Dispose();
            if (parts is not null)
                ZLinkMessageParts.DisposeAll(parts);
            throw;
        }
        ZLinkInboundOperationAdmission operationAdmission = default;
        // The ingress turn hands the record and its admission to the queue or to the
        // refusal. A failure before that returns both here.
        var handedOff = false;
        try
        {
            var state = new DurableActivationDispatch(received, completion, originalOperation);
            var acceptedJournalLength = ZLinkSpotAcceptedJournal.MeasureEncodedLength(
                received,
                request ? originalOperation.ReplyRouteId : 0
            );
            Func<ReadOnlyMemory<byte>> acceptedJournalFactory = () =>
                ZLinkSpotAcceptedJournal.Encode(
                    received,
                    request ? originalOperation.ReplyRouteId : 0
                );

            // The record must be accepted in this call's synchronous prefix when no
            // other turn holds either lane, as the blocking turn did; contention now
            // suspends this call instead of blocking its thread. The ingress turn
            // owns the admission once it starts; a turn that never starts returns it.
            operationAdmission = (
                await _runtime.TryAdmitInboundOperationAsync(request).ConfigureAwait(false)
            ).EnterInbound();
            await _serial
                .RunIngressAsync(() =>
                {
                    QueueApplicationSerialized(
                        static (activation, state, ct) =>
                            activation.DispatchQueuedApplicationRouteAsync(state, ct),
                        state,
                        acceptedJournalLength,
                        acceptedJournalFactory,
                        false,
                        operationAdmission,
                        admission =>
                        {
                            received.Dispose();
                            completion.TrySetException(
                                admission == ZLinkAcceptedWorkAdmission.Closing
                                    // Close released this incarnation's authority: the
                                    // owner fence refusal is made before admission.
                                    ? new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.Unavailable,
                                        "The Instance Spot incarnation released its authority."
                                    )
                                    {
                                        FrameworkFailureCode = (int)
                                            Pb.FrameworkErrorCode.SpotMoving,
                                    }
                                    : new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.ShuttingDown,
                                        "The Instance Spot activation queue stopped before admission."
                                    )
                            );
                        },
                        state.ReleaseForRelocation,
                        state.ReleaseForRelocation
                    );
                    handedOff = true;
                })
                .ConfigureAwait(false);
        }
        catch
        {
            if (!handedOff)
            {
                operationAdmission.Lease?.Dispose();
                received.Dispose();
            }
            throw;
        }
        // Once admitted, caller cancellation no longer removes the accepted
        // queue record or prevents terminal publication. A refused admission
        // has already completed the terminal with its failure.
        return completion.Task;
    }

    private async ValueTask DispatchQueuedApplicationRouteAsync(
        DurableActivationDispatch state,
        CancellationToken ct
    )
    {
        try
        {
            if (_successor is { } outcome)
            {
                var turn =
                    ZLinkSerialTurn.Current
                    ?? throw new InvalidOperationException(
                        "Accepted message retirement requires its original turn."
                    );
                var successor = await turn.YieldFrameworkCallAsync(
                        _ => new ValueTask<ZLinkSpotActivation?>(outcome.Task),
                        ct
                    )
                    .ConfigureAwait(false);
                if (successor is not null)
                {
                    await turn.YieldFrameworkCallAsync(
                            _ => new ValueTask<InstanceSpotActivationTerminal>(
                                state.Completion.Task
                            ),
                            ct
                        )
                        .ConfigureAwait(false);
                    return;
                }
            }
            await DispatchQueuedApplicationRouteAsync(state.Received, ct, state.Operation)
                .ConfigureAwait(false);
            if (!state.Request)
                state.Completion.TrySetResult(
                    new InstanceSpotActivationTerminal(
                        RequestResult.Ok,
                        Pb.FrameworkErrorCode.Unspecified,
                        []
                    )
                );
            else if (state.Operation is null || !state.Completion.Task.IsCompleted)
                state.Completion.TrySetResult(
                    new InstanceSpotActivationTerminal(
                        state.Operation is null ? RequestResult.Ok : RequestResult.InternalError,
                        state.Operation is null
                            ? Pb.FrameworkErrorCode.Unspecified
                            : Pb.FrameworkErrorCode.RequestFailed,
                        []
                    )
                );
        }
        catch (Exception error)
        {
            state.Fail(error);
        }
    }

    private ValueTask<InstanceSpotActivationTerminal> DispatchDurableActivationAsync(
        DurableActivationDispatch state
    )
    {
        var received = state.Received;
        var journalLength = ZLinkSpotAcceptedJournal.MeasureEncodedLength(
            received,
            state.Request ? received.RequestSeq!.Value : 0
        );
        var admission = _serial.QueueAcceptedOnLane(
            journalLength,
            () =>
                ZLinkSpotAcceptedJournal.Encode(
                    received,
                    state.Request ? received.RequestSeq!.Value : 0
                ),
            (activation, ct) => activation.DispatchQueuedApplicationRouteAsync(state, ct),
            state.ReleaseForRelocation,
            false,
            out _,
            state
        );
        if (admission != ZLinkAcceptedWorkAdmission.Accepted)
        {
            received.Dispose();
            state.Completion.TrySetException(
                new ZLinkFrameworkException(
                    admission.ErrorKind(),
                    "Retained Instance Spot message admission failed."
                )
            );
        }
        return new ValueTask<InstanceSpotActivationTerminal>(state.Completion.Task);
    }

    public ValueTask SubmitActorAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState runtimeState,
        ZlinkStreamHeader header,
        Message body,
        ZLinkSpotRelocationReplayAdmission? replayAdmission,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid
    )
    {
        var validatedReplay = ValidateRelocationReplayAdmission(runtimeState, replayAdmission);
        return _actorDispatchSubmitter.Async(
            actor,
            runtimeState,
            header,
            body,
            validatedReplay?.Seal.QueueSeal,
            validatedReplay?.QueueReservation,
            cancellationToken,
            sourceSessionRid
        );
    }

    private sealed record DurableActivationDispatch(
        ZLinkBackendRouteReceived Received,
        TaskCompletionSource<InstanceSpotActivationTerminal> Completion,
        InstanceSpotActivationOperation? Operation,
        Action<Exception>? OnFailure = null
    )
    {
        internal bool Request => Received.CanReply;

        internal void Fail(Exception error)
        {
            try
            {
                OnFailure?.Invoke(error);
            }
            finally
            {
                Received.Dispose();
                Completion.TrySetException(error);
            }
        }

        internal void ReleaseForRelocation() =>
            Fail(
                ZLinkDispatchErrorReporter.WithBoundary(
                    new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "The Instance Spot activation queue released its accepted record.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    ),
                    Pb.FrameworkErrorCode.RouteNotConnected
                )
            );
    }

    internal bool HasPendingCreationIntent =>
        _serial.HasPendingAcceptedState(PendingCreationIntent());

    // Spot messaging §7 step 3: the Reincarnate decision and the end of
    // retained admission for this incarnation are one decision of its queue.
    internal ValueTask<bool> HasPendingCreationIntentOrSealAdmissionAsync() =>
        _serial.HasPendingAcceptedStateOrCloseApplicationAdmissionAsync(PendingCreationIntent());

    private Func<object, bool> PendingCreationIntent()
    {
        var now = checked(
            (ulong)_runtime.Registration.TimeProvider.GetUtcNow().ToUnixTimeMilliseconds()
        );
        return state =>
            state is DurableActivationDispatch pending
            && (
                pending.Operation is null
                || !pending.Operation.Value.IsRequest
                || pending.Operation.Value.DeadlineUnixMs > now
            );
    }

    internal Task PendingApplicationCompletion => _serial.PendingApplicationCompletion;

    internal void AbortCloseBoundary() => _serial.AbortCloseBoundary();

    internal ValueTask AwaitStartedCloseCallsAsync(CancellationToken cancellationToken) =>
        _serial.AwaitStartedCloseCallsAsync(cancellationToken);

    internal bool HasCommittedClose => _successor is not null;
    internal bool HasCompletedClose => _successor?.Task.IsCompleted == true;

    private (string SpotId, string Source, Task Completion)? CommittedClose =>
        _successor is { Task: { } completion }
            ? (SpotId, (string)completion.AsyncState!, completion)
            : null;

    internal ZLinkRelocationDecision GetRelocationDecision(ZLinkAuthoritySnapshot? authority = null)
    {
        if (IsDisposed || HasCommittedClose)
            return new(ZLinkRelocationEligibility.Skip);
        if (authority is not null && ZLinkUserSpotAuthorityPayloadCodec.IsSpotClosing(authority))
        {
            if (!IsLocalClosingAuthority(authority))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Closing authority for Spot '{SpotId}' does not match local generation or owner."
                );
            return new(ZLinkRelocationEligibility.Skip);
        }
        if (_serial.PendingClosingDecision is { } pending)
            return new(ZLinkRelocationEligibility.PendingClosing, pending);
        return new(ZLinkRelocationEligibility.Move);
    }

    private bool IsLocalClosingAuthority(ZLinkAuthoritySnapshot snapshot)
    {
        var descriptor = snapshot.Allocation.Descriptor;
        var owner = SourceOwnerToken;
        var nodeGeneration = SourceNodeLifecycleGeneration;
        if (
            ZLinkUserSpotAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var user)
            && user.State == ZLinkUserSpotAuthorityState.Closing
        )
            return MatchesLocalClosingAuthority(
                snapshot,
                descriptor,
                owner,
                nodeGeneration,
                ZLinkPlacementObjectKind.UserSpot,
                user.SpotId,
                user.OwnerId,
                user.OwnerLeaseGeneration,
                user.MeshName,
                user.NodeRid,
                user.NodeGeneration
            );

        if (
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                snapshot.Payload.Span,
                out var instance
            )
            && instance.State == ZLinkInstanceSpotAuthorityState.Closing
        )
            return MatchesLocalClosingAuthority(
                snapshot,
                descriptor,
                owner,
                nodeGeneration,
                ZLinkPlacementObjectKind.InstanceSpot,
                instance.SpotId,
                instance.OwnerId,
                instance.OwnerLeaseGeneration,
                instance.MeshName,
                instance.NodeRid,
                instance.NodeGeneration
            );

        return false;
    }

    private bool MatchesLocalClosingAuthority(
        ZLinkAuthoritySnapshot snapshot,
        ZLinkMeshNodeDescriptorKey descriptor,
        ZLinkLocationOwnerToken owner,
        ulong nodeGeneration,
        ZLinkPlacementObjectKind objectKind,
        string spotId,
        string payloadOwnerId,
        ulong payloadOwnerLeaseGeneration,
        string meshName,
        RoutingId nodeRid,
        ulong payloadNodeGeneration
    ) =>
        snapshot.Allocation.ObjectKind == objectKind
        && string.Equals(spotId, SpotId, StringComparison.Ordinal)
        && snapshot.ObjectGeneration == ObjectGeneration
        && owner.LeaseGeneration > 0
        && snapshot.OwnerLeaseGeneration > 0
        && owner.OwnerId == snapshot.OwnerId
        && owner.LeaseGeneration == snapshot.OwnerLeaseGeneration
        && string.Equals(payloadOwnerId, snapshot.OwnerId, StringComparison.Ordinal)
        && payloadOwnerLeaseGeneration == (ulong)snapshot.OwnerLeaseGeneration
        && string.Equals(meshName, MeshName, StringComparison.Ordinal)
        && string.Equals(descriptor.MeshName, MeshName, StringComparison.Ordinal)
        && descriptor.Rid == NodeRid
        && snapshot.Allocation.DescriptorLifecycleGeneration == nodeGeneration
        && nodeRid == NodeRid
        && payloadNodeGeneration == nodeGeneration;

    internal async ValueTask<ZLinkRelocationEligibility> WaitForRelocationDecisionAsync(
        CancellationToken cancellationToken,
        ZLinkAuthoritySnapshot? authority = null
    )
    {
        while (true)
        {
            var decision = GetRelocationDecision(authority);
            if (decision.Eligibility != ZLinkRelocationEligibility.PendingClosing)
                return decision.Eligibility;
            await decision.PendingClosing!.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    internal void BeginCommittedClose(string source)
    {
        _successor = new(source, TaskCreationOptions.RunContinuationsAsynchronously);
        CancelRelocationReadyWait();
        _serial.CompleteClosingDecision(committed: true);
        _serial.SchedulePendingApplications();
    }

    internal ZLinkSpotActivation? CompletedSuccessor =>
        _successor is { Task.IsCompletedSuccessfully: true } outcome ? outcome.Task.Result : null;

    internal ValueTask SetSuccessorAsync(
        ZLinkSpotActivation? successor,
        ZLinkAuthoritySnapshot? authority,
        ZLinkFrameworkException? intentFailure,
        Func<Func<ValueTask>, ValueTask> commit
    )
    {
        return commit(CompleteSuccessorAsync);

        async ValueTask CompleteSuccessorAsync()
        {
            await _serial
                .VisitPendingAcceptedStateAsync(
                    successor?._serial,
                    state =>
                    {
                        if (state is DurableActivationDispatch pending && authority is { } snapshot)
                        {
                            pending.Received.RebindAuthority(
                                snapshot.Allocation.DescriptorLifecycleGeneration,
                                snapshot.AuthorityOwnerGeneration,
                                checked((ulong)snapshot.OwnerLeaseGeneration)
                            );
                            _ = successor!.DispatchDurableActivationAsync(pending);
                        }
                    }
                )
                .ConfigureAwait(false);
            if (intentFailure is null)
                _successor!.TrySetResult(successor);
            else
            {
                _successor!.TrySetException(intentFailure);
                _ = _successor.Task.Exception;
            }
            _serial.SchedulePendingApplications();
        }
    }

    internal void SetSuccessorFailure(Exception error)
    {
        _successor!.TrySetException(
            error is ZLinkFrameworkException
                ? error
                : new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InternalFailure,
                    "Spot Close incarnation initialization or cleanup failed.",
                    innerException: error
                )
        );
        _ = _successor.Task.Exception;
        _serial.SchedulePendingApplications();
    }

    public ValueTask<ZLinkActorReply> SubmitActorForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState runtimeState,
        ZlinkStreamHeader header,
        Message body,
        ZLinkSpotRelocationReplayAdmission? replayAdmission,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid,
        Action<ZLinkActorReply>? registerReply = null,
        TimeSpan? requestDeadline = null
    )
    {
        var validatedReplay = ValidateRelocationReplayAdmission(runtimeState, replayAdmission);
        return _actorDispatchSubmitter.SubmitForReplyAsync(
            actor,
            runtimeState,
            header,
            body,
            validatedReplay?.Seal.QueueSeal,
            validatedReplay?.QueueReservation,
            cancellationToken,
            sourceSessionRid,
            registerReply,
            requestDeadline
        );
    }

    internal ZLinkSpotRelocationActorQueueReservation ReserveRelocationActorReplay(
        ZLinkSpotRelocationSeal seal,
        string actorId
    )
    {
        ArgumentNullException.ThrowIfNull(seal);
        return _serial.ReserveRelocationActorQueue(seal.QueueSeal, actorId);
    }

    private ZLinkSpotRelocationReplayAdmission? ValidateRelocationReplayAdmission(
        ZLinkActorRuntimeState runtimeState,
        ZLinkSpotRelocationReplayAdmission? replayAdmission
    )
    {
        if (replayAdmission is null)
            return null;
        if (
            !ReferenceEquals(replayAdmission.Activation, this)
            || !runtimeState.Handoff.IsAuthorityCommitted(replayAdmission.HandoffId)
        )
            throw new InvalidOperationException(
                "SPOT relocation replay admission does not match the target activation and Actor handoff."
            );
        return replayAdmission;
    }

    public async ValueTask CloseAsync(CancellationToken cancellationToken)
    {
        await CloseAsync(
                ZLinkSpotCloseReason.ExplicitClose,
                ZLinkSpotClosingDeadline.After(DefaultRequestTimeout, RuntimeTimeProvider),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask CloseAsync(
        ZLinkSpotCloseReason reason,
        ZLinkSpotClosingDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        if (!TryBeginClosing())
        {
            await _closingCompleted.Task.ConfigureAwait(false);
            return;
        }
        try
        {
            _ = await _serial
                .ExecuteQuiescentLifecycleAsync(
                    async (activation, ct) =>
                    {
                        await activation.RunClosingAsync(reason, deadline).ConfigureAwait(false);
                        return true;
                    },
                    cancellationToken,
                    reason
                )
                .ConfigureAwait(false);
        }
        finally
        {
            _closingCompleted.TrySetResult();
        }
    }

    private readonly TaskCompletionSource _closingCompleted = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    private enum ClosingState
    {
        Open,
        Other,
        PerActorRelocation,
    }

    private bool TryBeginClosing(bool perActorDrained = false)
    {
        var state = perActorDrained ? ClosingState.PerActorRelocation : ClosingState.Other;
        if (
            Interlocked.CompareExchange(ref _closingState, (int)state, (int)ClosingState.Open)
            != (int)ClosingState.Open
        )
            return false;

        if (!perActorDrained)
            CompleteUnsuccessfulPerActorRelocationClosing();
        return true;
    }

    private void CompleteUnsuccessfulPerActorRelocationClosing() =>
        Volatile.Read(ref _perActorShellRelocation)?.ClosingOutcome.TrySetResult(false);

    private Task<bool>? PerActorRelocationClosingOutcome =>
        Volatile.Read(ref _perActorShellRelocation)?.ClosingOutcome.Task;

    internal async ValueTask InvokeRelocationClosingAfterCommitAsync(bool perActorDrained = false)
    {
        if (!TryBeginClosing(perActorDrained))
            return;

        var outcome = perActorDrained
            ? Volatile.Read(ref _perActorShellRelocation)?.ClosingOutcome
            : null;
        var succeeded = false;
        try
        {
            await RunClosingAsync(ZLinkSpotCloseReason.RelocationOut, deadline: null)
                .ConfigureAwait(false);
            succeeded = true;
        }
        finally
        {
            outcome?.TrySetResult(succeeded);
            _closingCompleted.TrySetResult();
        }
    }

    internal async ValueTask InvokePerActorRelocationClosingAfterDrainAsync(
        Task messageFollowDrained,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(messageFollowDrained);
        _ =
            PerActorShellRelocationPlan
            ?? throw new InvalidOperationException(
                "Only a relocated PerActor User Spot can complete source shell closing."
            );
        try
        {
            await Task.WhenAll(
                    messageFollowDrained,
                    WaitForPerActorMembersDrainedAsync(cancellationToken)
                )
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Detached runtime cleanup may cancel before Message Follow or the
            // last member drains. The source shell is still valid here, so its
            // terminal lifecycle callback must precede scope teardown.
            await InvokeRelocationClosingAfterCommitAsync().ConfigureAwait(false);
            return;
        }
        await InvokeRelocationClosingAfterCommitAsync(perActorDrained: true).ConfigureAwait(false);
    }

    internal async ValueTask<bool> TryCloseIfNoActorsAsync(
        ZLinkSpotCloseReason reason,
        ZLinkSpotClosingDeadline deadline,
        bool requireNoActors,
        CancellationToken cancellationToken
    )
    {
        if (
            reason == ZLinkSpotCloseReason.IdleEvicted
            && (JoinedActorCount != 0 || HasIdleRelocationParticipation || HasRunningWorkers)
        )
            return false;

        var entered = false;
        try
        {
            return await _serial
                .ExecuteQuiescentLifecycleAsync(
                    async (activation, ct) =>
                    {
                        entered = true;
                        //  Shutdown은 member actor가 남아 있어도 closing callback을
                        //  알리고 정리해야 한다(spec 28 §178). 가드를 무조건 걸면
                        //  callback조차 불리지 않는다. Relocate와 일반 close는
                        //  actor를 옮긴 뒤 닫으므로 가드를 그대로 유지한다.
                        if (requireNoActors && activation._actors.Count > 0)
                            return false;
                        if (
                            reason == ZLinkSpotCloseReason.IdleEvicted
                            && (
                                activation._serial.HasPendingApplicationWork
                                || activation.HasRunningWorkers
                            )
                        )
                            return false;

                        cancellationToken.ThrowIfCancellationRequested();
                        if (activation.TryBeginClosing())
                            await activation
                                .RunClosingAsync(reason, deadline)
                                .ConfigureAwait(false);
                        return true;
                    },
                    cancellationToken,
                    reason
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
            when (!entered
                && error
                    is ObjectDisposedException
                        or ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.ShuttingDown }
                && Volatile.Read(ref _finalization) is { } finalization
            )
        {
            await finalization.ConfigureAwait(false);
            return true;
        }
    }

    internal ValueTask BeginCloseBoundaryAsync(CancellationToken cancellationToken) =>
        _serial.BeginCloseBoundaryAsync(cancellationToken);

    internal async ValueTask InvokeExplicitClosingAsync(
        ZLinkSpotClosingDeadline? deadline,
        ZLinkSpotCloseReason reason = ZLinkSpotCloseReason.ExplicitClose
    )
    {
        if (!TryBeginClosing())
            return;
        try
        {
            await RunClosingAsync(reason, deadline).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            _runtime.ErrorSink.ReportRuntimeTaskException("spot-on-closing", exception);
        }
    }

    internal bool HasIdleRelocationParticipation =>
        HasRelocationParticipation(includeBarrier: true);

    internal bool HasIdleRelocationParticipationWithoutBarrier =>
        HasRelocationParticipation(includeBarrier: false);

    private bool HasRelocationParticipation(bool includeBarrier)
    {
        if (
            (includeBarrier && _serial.HasRelocationBarrier)
            || PerActorShellRelocationPlan is not null
            || Volatile.Read(ref _messageFollow) is not null
        )
            return true;
        return AwaitStateLane(
            _lane.RunAsync(() => _holdIngressForMessageFollow || _messageFollowPending.Count != 0)
        );
    }

    internal bool HasPendingApplicationWork => _serial.HasPendingApplicationWork;

    internal bool HasRelocationBarrier => _serial.HasRelocationBarrier;

    internal bool HasAnyBarrier => _serial.HasAnyBarrier;

    internal bool HasClosingSeal => _serial.HasClosingSeal;

    internal bool HasRunningWorkers => _workers.HasRunning;

    internal long LastApplicationWorkCompletedAt => _serial.LastApplicationWorkCompletedAt;

    private async ValueTask RunClosingAsync(
        ZLinkSpotCloseReason reason,
        ZLinkSpotClosingDeadline? deadline
    )
    {
        try
        {
            await _workers
                .DrainBeforeClosingAsync(() => _runtime.ShutdownClosingDeadline.HasValue)
                .ConfigureAwait(false);

            var shutdown = _runtime.ShutdownClosingDeadline;
            var hostShutdownActive =
                shutdown.HasValue && reason != ZLinkSpotCloseReason.HostShutdown;
            var effectiveDeadline =
                shutdown
                ?? deadline
                ?? ZLinkSpotClosingDeadline.After(DefaultRequestTimeout, RuntimeTimeProvider);

            await effectiveDeadline
                .RunAsync(
                    RuntimeTimeProvider,
                    signal =>
                        InvokeClosingAsync(
                            reason,
                            effectiveDeadline.WallTime,
                            signal,
                            hostShutdownActive
                        )
                )
                .ConfigureAwait(false);
        }
        finally
        {
            _closingCompleted.TrySetResult();
        }
    }

    protected abstract ValueTask InvokeClosingAsync(
        ZLinkSpotCloseReason reason,
        DateTimeOffset deadline,
        CancellationToken deadlineSignal,
        bool hostShutdownActive = false
    );

    private async ValueTask ExecuteSerializedAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken
    )
    {
        if (
            !await _serial
                .TryExecuteTargetPreparationAsync(operation, cancellationToken)
                .ConfigureAwait(false)
        )
            await _serial.ExecuteAsync(operation, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask ExecuteSerializedAsync<TState>(
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    )
    {
        if (
            !await _serial
                .TryExecuteTargetPreparationAsync(
                    (activation, ct) => operation(activation, state, ct),
                    cancellationToken
                )
                .ConfigureAwait(false)
        )
            await _serial.ExecuteAsync(operation, state, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask ExecuteApplicationSerializedAsync<TState>(
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    )
    {
        var operationAdmission = (
            await _runtime
                .TryAdmitInboundOperationAsync(countAsRequest: false)
                .ConfigureAwait(false)
        ).EnterInbound();
        if (!operationAdmission.Accepted)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "SPOT application admission is sealed for drain."
            );
        using (operationAdmission.Lease)
            await _serial.ExecuteAsync(operation, state, cancellationToken).ConfigureAwait(false);
    }

    // Native control reads and payload disposal progress independently of lifecycle
    // admission. The existing runtime task owner tracks their completion and failure.
    private bool QueueNativeControl(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation
    ) => _serial.TryRunDetached("spot-native-control", ct => operation(this, ct));

    private bool QueueSerialized<TState>(
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        Action? onSkipped = null
    )
    {
        var capturedOp = operation;
        var capturedState = state;
        return _serial.QueueLifecycle(
            (activation, ct) => capturedOp(activation, capturedState, ct),
            onSkipped
        );
    }

    private async ValueTask QueueApplicationSerializedAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        bool countAsRequest,
        Action? onRejected = null
    )
    {
        var operationAdmission = (
            await _runtime.TryAdmitInboundOperationAsync(countAsRequest).ConfigureAwait(false)
        ).EnterInbound();
        if (!operationAdmission.Accepted)
        {
            onRejected?.Invoke();
            ReportUnobservedInboundAdmission("spot-inbound-admission", onRejected is null);
            return;
        }

        var admission = await _serial
            .QueueWithAdmissionAsync(
                async (activation, ct) =>
                {
                    using (operationAdmission.Lease)
                        await operation(activation, ct).ConfigureAwait(false);
                },
                () =>
                {
                    operationAdmission.Lease.Dispose();
                    onRejected?.Invoke();
                },
                reportUnobservedAdmission: onRejected is null
            )
            .ConfigureAwait(false);
        if (admission != ZLinkSerialPostAdmission.Accepted)
            operationAdmission.Lease.Dispose();
    }

    private bool QueueApplicationSerializedNext(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        bool countAsRequest,
        Action? onRejected = null
    )
    {
        var operationAdmission = _runtime.TryEnterInboundOperation(countAsRequest);
        if (!operationAdmission.Accepted)
        {
            onRejected?.Invoke();
            ReportUnobservedInboundAdmission("spot-inbound-admission-next", onRejected is null);
            return false;
        }

        var admission = _serial.QueueNextWithAdmission(
            async (activation, ct) =>
            {
                using (operationAdmission.Lease)
                    await operation(activation, ct).ConfigureAwait(false);
            },
            () =>
            {
                operationAdmission.Lease.Dispose();
                onRejected?.Invoke();
            },
            reportUnobservedAdmission: onRejected is null
        );
        if (admission != ZLinkSerialPostAdmission.Accepted)
            operationAdmission.Lease.Dispose();
        return admission == ZLinkSerialPostAdmission.Accepted;
    }

    private bool QueueApplicationSerialized<TState>(
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        bool countAsRequest,
        Action? onRejected = null
    )
    {
        var operationAdmission = _runtime.TryEnterInboundOperation(countAsRequest);
        if (!operationAdmission.Accepted)
        {
            onRejected?.Invoke();
            return false;
        }

        var queued = QueueSerialized(
            async (activation, captured, ct) =>
            {
                using (operationAdmission.Lease)
                    await operation(activation, captured, ct).ConfigureAwait(false);
            },
            state,
            () =>
            {
                operationAdmission.Lease.Dispose();
                onRejected?.Invoke();
            }
        );
        if (!queued)
            operationAdmission.Lease.Dispose();
        return queued;
    }

    private void ReportUnobservedInboundAdmission(string operation, bool unobserved)
    {
        if (!unobserved)
            return;
        _runtime.ErrorSink.ReportRuntimeTaskException(
            operation,
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                "SPOT application admission was closed before the work was queued."
            )
        );
    }

    private bool QueueApplicationSerialized<TState>(
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        int acceptedJournalLength,
        Func<ReadOnlyMemory<byte>> acceptedJournalFactory,
        bool previousOwnerMessageFollow,
        ZLinkInboundOperationAdmission operationAdmission,
        Action<ZLinkAcceptedWorkAdmission> onRejected,
        Action onMoving,
        Action relocationRelease
    )
    {
        if (!operationAdmission.Accepted)
        {
            onRejected(ZLinkAcceptedWorkAdmission.Closed);
            return false;
        }

        var capturedOperation = operation;
        var capturedState = state;
        var released = 0;
        void ReleaseForRelocation()
        {
            if (Interlocked.Exchange(ref released, 1) != 0)
                return;
            operationAdmission.Lease.Dispose();
            relocationRelease();
        }

        var admission = _serial.QueueAcceptedOnLane(
            acceptedJournalLength,
            acceptedJournalFactory,
            async (activation, ct) =>
            {
                using (operationAdmission.Lease)
                    await capturedOperation(activation, capturedState, ct).ConfigureAwait(false);
            },
            ReleaseForRelocation,
            previousOwnerMessageFollow,
            out _,
            state
        );
        if (admission == ZLinkAcceptedWorkAdmission.Accepted)
            return true;

        operationAdmission.Lease.Dispose();
        if (admission == ZLinkAcceptedWorkAdmission.RelocationMoving)
            onMoving();
        else
            onRejected(admission);
        return false;
    }

    private TimeSpan? CaptureRequestDeadline(ZLinkBackendRouteReceived received) =>
        CaptureRequestDeadline(received, RuntimeTimeProvider);

    internal static TimeSpan? CaptureRequestDeadline(
        ZLinkBackendRouteReceived received,
        TimeProvider clock
    )
    {
        try
        {
            var header = received.ApplicationPayloadView is { } view
                ? ZLinkEnvelopeCodec.DecodeHeader(view, validateFlow: false)
                : ZLinkEnvelopeCodec.DecodeHeader(received.Parts, validateFlow: false);
            if (!ZLinkClientServerReplyQueue.TryParseDeadline(header.DeadlineText, out var due))
                return null;
            if (due <= received.ReceivedAt)
                return null;
            // Mesh operation deadlines use system UTC. Only the remaining budget
            // crosses into the execution clock, which can advance independently.
            return clock.GetElapsedTime(0) + (due - DateTimeOffset.UtcNow);
        }
        catch (ZLinkEnvelopeProtocolException)
        {
            // The normal dispatch path owns protocol errors.
            return null;
        }
    }

    private bool QueueApplicationRouteSerialized(
        ZLinkBackendRouteReceived received,
        ZLinkInboundOperationAdmission operationAdmission,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource
    )
    {
        var replyRouteId = 0UL;
        if (received.CanReply)
        {
            if (
                received.OperationId == default
                || received.RequestSeq is not { } correlation
                || correlation == 0
            )
            {
                operationAdmission.Lease.Dispose();
                received.Dispose();
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    "A Spot request has no source-owned reply correlation."
                );
            }
            received.RequestDeadline = CaptureRequestDeadline(received);
            replyRouteId = correlation;
        }
        int acceptedJournalLength;
        try
        {
            acceptedJournalLength = ZLinkSpotAcceptedJournal.MeasureEncodedLength(
                received,
                replyRouteId,
                requestSource
            );
        }
        catch
        {
            operationAdmission.Lease.Dispose();
            received.Dispose();
            throw;
        }
        Func<ReadOnlyMemory<byte>> acceptedJournalFactory = () =>
            ZLinkSpotAcceptedJournal.Encode(received, replyRouteId, requestSource);

        var state = received.InstanceIntent
            ? new DurableActivationDispatch(
                received,
                new(TaskCreationOptions.RunContinuationsAsynchronously),
                null,
                error =>
                    _dispatcher.RejectApplicationRouteForFailure(
                        received,
                        RuntimeSpotId,
                        ChannelName,
                        error,
                        _runtime.Flow.CaptureEnabled
                    )
            )
            : null;
        if (state is not null)
            return QueueApplicationSerialized(
                static (activation, retained, ct) =>
                    activation.DispatchQueuedApplicationRouteAsync(retained, ct),
                state,
                acceptedJournalLength,
                acceptedJournalFactory,
                received.MessageFollowHopCount != 0,
                operationAdmission,
                RejectAdmission,
                state.ReleaseForRelocation,
                state.ReleaseForRelocation
            );

        return QueueApplicationSerialized(
            static (activation, state, ct) =>
                activation.DispatchQueuedApplicationRouteAsync(state, ct),
            received,
            acceptedJournalLength,
            acceptedJournalFactory,
            received.MessageFollowHopCount != 0,
            operationAdmission,
            RejectAdmission,
            () =>
            {
                if (!TryHoldForMessageFollow(received, acceptedJournalLength))
                    ZLinkSpotActivationDispatcher.RejectApplicationRouteForRelocation(
                        received,
                        ChannelName,
                        _runtime
                    );
            },
            received.Dispose
        );

        void RejectAdmission(ZLinkAcceptedWorkAdmission admission)
        {
            if (
                received.InstanceIntent
                && admission == ZLinkAcceptedWorkAdmission.Closing
                && received.TryReplyTerminal(
                    RequestResult.Conflict,
                    (uint)Pb.FrameworkErrorCode.SpotMoving,
                    out var submitResult
                )
            )
            {
                if (submitResult != SubmitResult.Ok)
                    _runtime.ErrorSink.ReportRuntimeTaskException(
                        "instance-spot-closing-reply",
                        new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submitResult)
                    );
                received.Dispose();
                return;
            }
            ZLinkSpotActivationDispatcher.RejectApplicationRouteForDrain(
                received,
                ChannelName,
                admission,
                _runtime,
                // Instance intent can be forwarded and refused by a successor.
                received.InstanceIntent
                    ? null
                    : CommittedClose
            );
        }
    }

    private async ValueTask DispatchQueuedApplicationRouteAsync(
        ZLinkBackendRouteReceived received,
        CancellationToken cancellationToken,
        InstanceSpotActivationOperation? originalOperation = null
    )
    {
        if (received.RequestDeadline is { } deadline && _runtime.ExpiredAtReopening(deadline))
        {
            if (received.TryReplyTerminal(RequestResult.TimedOut, 0, out _))
                received.Dispose();
            else
                _dispatcher.RejectApplicationRouteForFailure(
                    received,
                    RuntimeSpotId,
                    ChannelName,
                    ZLinkRequestFailureMapper.CreateTimedOutRequestException("Spot request"),
                    _runtime.Flow.CaptureEnabled
                );
            return;
        }
        if (
            originalOperation is { IsRequest: true } operation
            && operation.DeadlineUnixMs
                <= checked(
                    (ulong)_runtime.Registration.TimeProvider.GetUtcNow().ToUnixTimeMilliseconds()
                )
        )
        {
            received.Dispose();
            throw ZLinkRequestFailureMapper.CreateTimedOutRequestException(
                "Instance Spot accepted message"
            );
        }
        if (
            RejectNonIntentClosing(
                received,
                originalOperation is not null || received.InstanceIntent
            )
        )
            return;
        if (HasClosingSeal)
        {
            if (originalOperation is not null || received.InstanceIntent)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "The accepted Instance Spot message has no successor after Close."
                );
            ZLinkSpotActivationDispatcher.RejectApplicationRouteForRelocation(
                received,
                ChannelName,
                _runtime
            );
            return;
        }
        // A route can enter the serial queue immediately before relocation
        // seals the Spot. Re-evaluate Message Follow at execution time so
        // that queued work cannot run on the source after authority moved.
        switch (TryMessageFollow(received))
        {
            case ZLinkSpotMessageFollowResult.Followed:
                return;
            case ZLinkSpotMessageFollowResult.StaleRejected:
                ZLinkSpotActivationDispatcher.RejectApplicationRouteForStaleMessageFollow(
                    received,
                    ChannelName,
                    _runtime
                );
                return;
            case ZLinkSpotMessageFollowResult.Full:
                ZLinkSpotActivationDispatcher.RejectApplicationRouteForRelocation(
                    received,
                    ChannelName,
                    _runtime
                );
                return;
            case ZLinkSpotMessageFollowResult.NotApplicable:
                await _dispatcher
                    .DispatchRouteAsync(received, cancellationToken)
                    .ConfigureAwait(false);
                return;
            default:
                throw new InvalidOperationException("Unknown Spot Message Follow result.");
        }
    }

    private bool RejectNonIntentClosing(ZLinkBackendRouteReceived received, bool hasIntent)
    {
        if (!HasCommittedClose || hasIntent)
            return false;
        ZLinkSpotActivationDispatcher.RejectApplicationRouteForDrain(
            received,
            ChannelName,
            ZLinkAcceptedWorkAdmission.Closing,
            _runtime,
            CommittedClose
        );
        return true;
    }

    private bool TryQueueActorFrames(
        ZLinkSpotActorFrameBatch frames,
        ZLinkInboundOperationAdmission operationAdmission
    )
    {
        var acceptedOperation = operationAdmission.CaptureOperation();
        Func<CancellationToken, ValueTask> dispatch = async ct =>
        {
            using (operationAdmission.Lease)
            using (ZLinkFrameworkRuntime.EnterAcceptedOperation(acceptedOperation))
                await _dispatcher
                    .DispatchActorFramesAsync(frames, _serial, ct)
                    .ConfigureAwait(false);
        };
        return _serial.TryRunActorIngress(_runtime, dispatch);
    }

    private async ValueTask DispatchSubscriptionsAsync(CancellationToken cancellationToken)
    {
        await _dispatcher.DispatchSubscriptionsAsync(cancellationToken).ConfigureAwait(false);
    }

    private ValueTask DispatchActorLifecycleDrainAsync(CancellationToken cancellationToken)
    {
        var startedAt = Stopwatch.GetTimestamp();
        var count = 0;
        long bytes = 0;
        while (true)
        {
            if (ZLinkReceiveBatchBudget.IsExhausted(count, bytes, startedAt))
            {
                if (!cancellationToken.IsCancellationRequested)
                    QueueNativeControl(
                        static (activation, ct) => activation.DispatchActorLifecycleDrainAsync(ct)
                    );
                return ValueTask.CompletedTask;
            }
            var lifecycle = NativeSpot.RecvActorLifecycle(RecvFlags.DontWait);
            if (lifecycle is null)
                return ValueTask.CompletedTask;
            count++;
            bytes = checked(bytes + (lifecycle.Value.Info.CurrentActor?.ActorId?.Length ?? 0));
            var captured = lifecycle.Value;
            QueueSerialized(
                static (activation, state, ct) =>
                    activation.DispatchActorLifecycleEventAsync(state, ct),
                captured,
                () => captured.ApplicationJobAdmission?.Dispose()
            );
        }
    }

    private async ValueTask DispatchActorLifecycleEventAsync(
        ZLinkBackendSpotActorLifecycleEvent lifecycle,
        CancellationToken cancellationToken
    )
    {
        using var applicationAdmission = lifecycle.ApplicationJobAdmission is { } admission
            ? ZLinkApplicationJobQueueInvocation.Enter(admission)
            : null;
        if (lifecycle.Kind != ZLinkBackendActorLifecycleEventKind.Disconnected)
            return;
        var actorId = lifecycle.Info.CurrentActor?.ActorId;
        if (actorId is null)
            return;
        if (
            _actors.TryGetActor(ZLinkActorId.FromBoundary(actorId, nameof(actorId)), out var actor)
            && actor is not null
        )
        {
            await NotifyActorDisconnectedCoreAsync(actor, cancellationToken).ConfigureAwait(false);
            return;
        }
        await _runtime
            .NotifyActorDisconnectedByIdAsync(actorId, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask DispatchActorJoinDrainTurnAsync(CancellationToken cancellationToken)
    {
        if (
            await _dispatcher
                .DispatchActorJoinDrainAsync(cancellationToken, _serial)
                .ConfigureAwait(false) && !cancellationToken.IsCancellationRequested
        )
            QueueNativeControl(
                static (activation, ct) => activation.DispatchActorJoinDrainTurnAsync(ct)
            );
    }

    private async ValueTask<bool> InvokeTimerAsync(
        ZLinkSpotTimerDescriptor descriptor,
        ZLinkTimerTick tick,
        CancellationToken cancellationToken
    )
    {
        await HandlerInvoker
            .InvokeTimerAsync(descriptor, tick, cancellationToken)
            .ConfigureAwait(false);
        return true;
    }

    internal async ValueTask<ZLinkSpotRelocationSeal> SealRelocationAsync(
        CancellationToken cancellationToken
    ) =>
        await SealRelocationAsync(allowActorClaims: false, cancellationToken).ConfigureAwait(false);

    internal ValueTask<ZLinkSpotRelocationSeal?> SealRelocationForRetireAsync(
        bool allowActorClaims,
        CancellationToken cancellationToken
    ) => SealRelocationCoreAsync(allowActorClaims, waitForClosing: true, cancellationToken);

    internal async ValueTask<ZLinkSpotRelocationSeal> SealRelocationAsync(
        bool allowActorClaims,
        CancellationToken cancellationToken
    ) =>
        await SealRelocationCoreAsync(allowActorClaims, waitForClosing: false, cancellationToken)
            .ConfigureAwait(false)
        ?? throw new InvalidOperationException(
            "SPOT execution lanes are already sealed for relocation."
        );

    private async ValueTask<ZLinkSpotRelocationSeal?> SealRelocationCoreAsync(
        bool allowActorClaims,
        bool waitForClosing,
        CancellationToken cancellationToken
    )
    {
        _runtime.LocationLifecycle?.EnsureRelocationAdmissionOpen();
        IReadOnlyList<ZLinkRelocationLogicalTimer>? boundaryTimers = null;
        ZLinkSpotExecutionRelocationSeal? queueSeal = null;
        // A seal that refuses member Actor claims is the unit seal of those
        // members too (host relocation §7, relocation 04 §4.2). Their handoff
        // capture starts before the Spot refuses their claims, so a member
        // frame accepted after this point is held for the handoff instead of
        // being refused by the sealed Spot. The Spot turn gate, not the Actor
        // mailbox, already orders member turns against this seal.
        var capturedMembers = new List<ZLinkActorRuntimeState>();
        try
        {
            if (waitForClosing)
            {
                if (
                    await WaitForRelocationDecisionAsync(cancellationToken).ConfigureAwait(false)
                    == ZLinkRelocationEligibility.Skip
                )
                    return null;
            }
            if (!allowActorClaims)
                foreach (var member in _actors.Snapshot())
                {
                    if (
                        !_runtime.TryGetActorState(member.Context.ActorId, out var state)
                        || !ReferenceEquals(state.Actor, member)
                    )
                        throw new ZLinkRelocationDataLostException(
                            $"Actor '{member.Context.ActorId}' has no source instance."
                        );
                    if (waitForClosing)
                    {
                        if (
                            !await state
                                .TryBeginMemberHandoffCaptureAsync(cancellationToken)
                                .ConfigureAwait(false)
                        )
                            continue;
                    }
                    else
                        state.Handoff.BeginCapture();
                    capturedMembers.Add(state);
                }
            queueSeal = waitForClosing
                ? await _serial
                    .SealRelocationForRetireAsync(
                        allowActorClaims,
                        ReserveBoundarySequences,
                        cancellationToken
                    )
                    .ConfigureAwait(false)
                : await _serial
                    .SealRelocationAsync(
                        allowActorClaims,
                        ReserveBoundarySequences,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            if (queueSeal is null)
            {
                _timers.Resume();
                foreach (var state in capturedMembers)
                    await _runtime
                        .RestoreStandaloneActorRelocationSourceAsync(state, MeshName)
                        .ConfigureAwait(false);
                return null;
            }
            _ =
                boundaryTimers
                ?? throw new InvalidOperationException(
                    "SPOT relocation timer boundary snapshot was not created."
                );
            if (allowActorClaims)
                return new ZLinkSpotRelocationSeal(queueSeal, [], []);
            var logicalTimers = await _timers
                .SnapshotFrozenRelocationAfterDispatchesAsync(cancellationToken)
                .ConfigureAwait(false);
            var pendingTimerCount = logicalTimers.Count(static timer =>
                ZLinkSpotTimerRelocationCodec.Decode(timer).Timer.PendingTick.HasValue
            );
            if (pendingTimerCount > queueSeal.QueueSeal.ReservedAcceptedSequences)
                throw new InvalidOperationException(
                    "SPOT relocation produced more pending timer ticks after its frozen boundary."
                );
            var nextPendingSequence = queueSeal.QueueSeal.FirstReservedSequence;
            logicalTimers = logicalTimers
                .Select(timer =>
                {
                    var snapshot = ZLinkSpotTimerRelocationCodec.Decode(timer);
                    return snapshot.Timer.PendingTick.HasValue
                        ? timer with
                        {
                            PendingAcceptedSequence = nextPendingSequence++,
                        }
                        : timer;
                })
                .ToArray();
            return new ZLinkSpotRelocationSeal(queueSeal, logicalTimers, capturedMembers);
        }
        catch
        {
            if (queueSeal is not null)
                await _serial.TryAbortRelocationAsync(queueSeal).ConfigureAwait(false);
            _timers.Resume();
            foreach (var state in capturedMembers)
                await _runtime
                    .RestoreStandaloneActorRelocationSourceAsync(state, MeshName)
                    .ConfigureAwait(false);
            throw;
        }

        int ReserveBoundarySequences()
        {
            boundaryTimers = _timers.FreezeRelocation();
            if (allowActorClaims)
                return 0;
            // Reserve pending-tick sequences at the same queue
            // boundary. A dispatch that finishes immediately after
            // the freeze may remove its pending tick, but the
            // frozen timer cannot create another pending tick and
            // no later held ingress can overtake a retained tick.
            return boundaryTimers.Count(static timer =>
                ZLinkSpotTimerRelocationCodec.Decode(timer).Timer.PendingTick.HasValue
            );
        }
    }

    internal bool IsRelocationReady => _serial.IsRelocationReady;

    internal bool IsPerActorShellRelocationReady => _serial.IsPerActorShellRelocationReady;

    internal ZLinkRelocationInterruptionOperation StartRelocationInterruption(bool instanceSpot) =>
        _runtime.RelocationInterruption.Start(
            instanceSpot ? ZLinkRelocationUnitKind.InstanceSpot : ZLinkRelocationUnitKind.UserSpot,
            instanceSpot ? null
                : ExecutionMode == ZLinkUserSpotExecutionMode.PerActor ? "per_actor"
                : "spot_wide"
        );

    internal ulong SourceNodeLifecycleGeneration =>
        _runtime.GetSpotNodeRuntime(MeshName, NodeRid).Node.MeshStatus().LifecycleGeneration;

    internal ZLinkLocationOwnerToken SourceOwnerToken =>
        _runtime.LocationLifecycle?.OwnerToken
        ?? throw new ZLinkConfigurationException(
            "Location runtime is required for SPOT relocation."
        );

    internal ZLinkRemoteActorBoundSessionRoute CaptureActorBoundSessionRouteForRetire(
        string actorId
    )
    {
        if (
            !_runtime.TryGetActorState(actorId, out var actorState)
            || !actorState.TryGetBoundSession(out var session)
            || session.SessionNodeRid is not { } sessionNodeRid
        )
            return default;
        return new ZLinkRemoteActorBoundSessionRoute(
            NodeRid: sessionNodeRid,
            SessionRid: session.SessionRid,
            BindingToken: session.BindingToken,
            BindingGeneration: session.BindingGeneration,
            ObjectGeneration: session.ObjectGeneration,
            AuthorityOwnerGeneration: session.AuthorityOwnerGeneration,
            MeshName: session.MeshName.Value,
            TargetNodeGeneration: session.TargetNodeGeneration,
            OwnerLeaseGeneration: session.OwnerLeaseGeneration,
            SessionOwnerNodeGeneration: session.SessionOwnerNodeGeneration,
            AcceptedHighWater: session.AcceptedHighWater,
            SessionOwnerId: session.SessionOwnerId,
            SessionOwnerLeaseGeneration: session.SessionOwnerLeaseGeneration
        );
    }

    internal async ValueTask<ZLinkRemoteActorBoundSessionRoute> SealActorBoundSessionRouteForRetireAsync(
        string actorId,
        ZLinkSessionRelocationContext wireContext,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        CancellationToken cancellationToken
    )
    {
        var route = CaptureActorBoundSessionRouteForRetire(actorId);
        if (!route.IsBound)
            return route;
        var routeNodeRid =
            route.NodeRid
            ?? throw new InvalidOperationException(
                "A bound Session route requires a target NodeRid."
            );
        var response = await _runtime
            .SealSessionRelocationAsync(
                route.MeshName!,
                routeNodeRid,
                ZLinkSessionRelocationWire.CreateSeal(
                    actorId,
                    NodeRid,
                    route,
                    wireContext,
                    targetNodeRid,
                    targetNodeGeneration
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        return response.SealResult == Pb.SessionSealResult.BindingAbsent ? default : route;
    }

    internal async ValueTask AbortActorBoundSessionRouteSealForRetireAsync(
        string actorId,
        ZLinkRemoteActorBoundSessionRoute route,
        ZLinkSessionRelocationContext wireContext,
        CancellationToken cancellationToken
    )
    {
        if (!route.IsBound)
            return;
        var routeNodeRid =
            route.NodeRid
            ?? throw new InvalidOperationException(
                "A bound Session route requires a target NodeRid."
            );
        await _runtime
            .RouteSessionRelocationAsync(
                route.MeshName!,
                routeNodeRid,
                ZLinkSessionRelocationWire.CreateAbort(actorId, route, wireContext),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal void BeginMessageFollow(
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        ulong sourceAuthorityOwnerGeneration,
        ulong targetAuthorityOwnerGeneration,
        ZLinkLocationOwnerToken targetOwner
    )
    {
        var duration = _runtime.Registration.Locations.Options.MessageFollowDuration;
        if (duration <= TimeSpan.Zero)
        {
            RegisterInstanceSpotFollowLookup();
            RejectPendingMessageFollowRoutes();
            return;
        }
        var messageFollow = new ZLinkSpotMessageFollow(
            targetNodeRid,
            ObjectGeneration,
            SourceNodeLifecycleGeneration,
            targetNodeGeneration,
            sourceAuthorityOwnerGeneration,
            targetAuthorityOwnerGeneration,
            SourceOwnerToken,
            targetOwner,
            Stopwatch.GetElapsedTime(0) + duration
        );
        Volatile.Write(ref _messageFollow, messageFollow);
        RegisterInstanceSpotFollowLookup();
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"message_follow_registered target_rid={targetNodeRid}"
        );
        RelayPendingMessageFollowRoutes();
    }

    private void RegisterInstanceSpotFollowLookup()
    {
        if (this is ZLinkInstanceSpotActivation && NativeSpot is ZLinkBackendSpotWrapper backend)
            backend.SetInstanceSpotFollowRoute(FindInstanceSpotFollowRoute);
    }

    private ZLinkSpotMessageFollow? FindInstanceSpotFollowRoute(
        ZLinkServiceWireCodec.StatefulRecord frame
    ) =>
        FindMessageFollowRoute(
            frame.TargetSpotGeneration,
            frame.TargetNodeGeneration,
            frame.AuthorityOwnerGeneration,
            frame.OwnerLeaseGeneration,
            frame.MessageFollowHopCount,
            frame.ReadyInstanceRoute?.Authority.OwnerId,
            out _,
            out _
        );

    private ZLinkSpotMessageFollow? FindMessageFollowRoute(
        ulong objectGeneration,
        ulong nodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        byte hopCount,
        string? ownerId,
        out ZLinkSpotMessageFollow? registered,
        out TimeSpan now
    )
    {
        now = default;
        registered = Volatile.Read(ref _messageFollow);
        if (registered is null)
            return null;
        now = Stopwatch.GetElapsedTime(0);
        return
            (ownerId is null || ownerId == registered.SourceOwner.OwnerId)
            && registered.MatchesSourceRoute(
                objectGeneration,
                nodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                hopCount,
                now
            )
            && _runtime.LocationLifecycle?.IsOwnerLeaseValid(registered.SourceOwner) == true
            ? registered
            : null;
    }

    internal ValueTask WaitForMessageFollowDrainedAsync(CancellationToken cancellationToken)
    {
        var messageFollow = Volatile.Read(ref _messageFollow);
        return messageFollow is null
            ? ValueTask.CompletedTask
            : messageFollow.WaitForExpiryAndDrainAsync(cancellationToken);
    }

    private ZLinkSpotMessageFollowResult TryMessageFollow(ZLinkBackendRouteReceived received)
    {
        var messageFollow = FindMessageFollowRoute(
            ObjectGeneration,
            received.TargetNodeGeneration,
            received.AuthorityOwnerGeneration,
            received.OwnerLeaseGeneration,
            received.MessageFollowHopCount,
            received.ReadyInstanceRoute?.Authority.OwnerId,
            out var registered,
            out var now
        );
        if (registered is null)
            return ZLinkSpotMessageFollowResult.NotApplicable;
        var instanceOneWay =
            this is ZLinkInstanceSpotActivation
            && !received.CanReply
            && received.OperationId == default
            && (received.ReadyInstanceRoute is not null || received.MessageFollowHopCount != 0);
        if (
            messageFollow is null
            || (
                !instanceOneWay && (received.OperationId.High == 0 || received.OperationId.Low == 0)
            )
        )
        {
            // A mismatched frame is stale by itself. It must not revoke the
            // bounded Message Follow route for later frames that still carry
            // the exact source authority generations.
            var removeRoute = registered.ShouldRemoveAfterRejectedFrame(now);
            if (removeRoute)
                _ = Interlocked.CompareExchange(ref _messageFollow, null, registered);
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"{(removeRoute ? "message_follow_expired" : "message_follow_rejected")}"
            );
            return ZLinkSpotMessageFollowResult.StaleRejected;
        }
        if (instanceOneWay)
        {
            if (
                received.SourceNodeRid is not { } source
                || NativeSpot is not ZLinkBackendSpotWrapper backend
                || !backend.TryForwardInstanceSpot(received, source, messageFollow)
            )
                return ZLinkSpotMessageFollowResult.StaleRejected;

            received.Dispose();
            return ZLinkSpotMessageFollowResult.Followed;
        }
        Pb.MetadataFrame? metadata;
        long bytes;
        try
        {
            metadata = received.WireMetadata;
            bytes = ZLinkServiceWireCodec.MeasureSpotMessageFollowEncodedBytes(
                received.CanReply,
                received.OperationId,
                SpotId,
                SpotId,
                ObjectGeneration,
                messageFollow.TargetNodeRid,
                messageFollow.TargetNodeGeneration,
                messageFollow.TargetAuthorityOwnerGeneration,
                checked((ulong)messageFollow.TargetOwner.LeaseGeneration),
                checked((byte)(received.MessageFollowHopCount + 1)),
                received.Parts,
                metadata
            );
        }
        catch
        {
            received.Dispose();
            throw;
        }
        if (!messageFollow.TryAcquire(bytes, out var lease))
            return ZLinkSpotMessageFollowResult.Full;
        lease =
            lease
            ?? throw new InvalidOperationException(
                "Spot Message Follow admission did not return a lease."
            );
        if (!received.CanReply)
        {
            var retained = ZLinkRawRouterServicePort.CreateMessages(
                received.Parts,
                static part => Message.From(part)
            );
            var operationId = received.OperationId;
            var messageFollowHopCount = checked((byte)(received.MessageFollowHopCount + 1));
            received.Dispose();
            _ = CompleteOneWayMessageFollowAsync(
                messageFollow,
                operationId,
                messageFollowHopCount,
                received.SourceNodeRid,
                received.RequestSeq ?? 0,
                retained,
                metadata,
                lease
            );
            return ZLinkSpotMessageFollowResult.Followed;
        }

        if (NativeSpot is not IZLinkBackendSpotMessageFollower requestRelay)
        {
            lease.Dispose();
            return ZLinkSpotMessageFollowResult.StaleRejected;
        }
        var remainingTimeout = RemainingRequestTimeout(received, DateTimeOffset.UtcNow);
        if (remainingTimeout == TimeSpan.Zero)
        {
            lease.Dispose();
            received.Dispose();
            return ZLinkSpotMessageFollowResult.Followed;
        }
        var followed = SubmitSpotMessageFollowRequest(
            received,
            lease,
            callback =>
                requestRelay.MessageFollowRequestToSpot(
                    messageFollow.TargetNodeRid,
                    SpotId,
                    ObjectGeneration,
                    received.OperationId,
                    messageFollow.TargetNodeGeneration,
                    messageFollow.TargetAuthorityOwnerGeneration,
                    checked((ulong)messageFollow.TargetOwner.LeaseGeneration),
                    checked((byte)(received.MessageFollowHopCount + 1)),
                    received.DeadlineUnixMs,
                    received.Parts,
                    callback,
                    SendFlags.DontWait,
                    timeout: remainingTimeout,
                    metadata: metadata
                )
        )
            ? ZLinkSpotMessageFollowResult.Followed
            : ZLinkSpotMessageFollowResult.Full;
        if (followed == ZLinkSpotMessageFollowResult.Followed)
        {
            TrySendMessageFollowNotification(
                messageFollow,
                received.SourceNodeRid,
                received.RequestSeq ?? 0,
                received.OperationId,
                checked((byte)(received.MessageFollowHopCount + 1))
            );
            ZLinkFrameworkDebugLog.SpotDiscovery($"message_follow_relay");
        }
        return followed;
    }

    private async Task CompleteOneWayMessageFollowAsync(
        ZLinkSpotMessageFollow messageFollow,
        MeshOperationId operationId,
        byte messageFollowHopCount,
        RoutingId? sourceNodeRid,
        ulong replyRouteId,
        IReadOnlyList<Message> retained,
        Pb.MetadataFrame? metadata,
        ZLinkSpotMessageFollow.AdmissionLease admission
    )
    {
        try
        {
            var result = await _outbound
                .SendMessageFollowToSpotAsync(
                    messageFollow.TargetNodeRid,
                    SpotId,
                    ObjectGeneration,
                    operationId,
                    messageFollow.TargetNodeGeneration,
                    messageFollow.TargetAuthorityOwnerGeneration,
                    checked((ulong)messageFollow.TargetOwner.LeaseGeneration),
                    messageFollowHopCount,
                    retained,
                    StopToken,
                    metadata
                )
                .ConfigureAwait(false);
            if (result.Status == ZLinkOneWaySubmitStatus.Submitted)
            {
                TrySendMessageFollowNotification(
                    messageFollow,
                    sourceNodeRid,
                    replyRouteId,
                    operationId,
                    messageFollowHopCount
                );
                ZLinkFrameworkDebugLog.SpotDiscovery($"message_follow_relay");
                return;
            }

            _runtime.ErrorSink.ReportRuntimeTaskException(
                "spot-message-follow",
                new ZLinkRelocationDataLostException(
                    $"Message Follow for Spot '{SpotId}' ended with '{result.Status}'."
                )
            );
        }
        catch (Exception exception)
        {
            _runtime.ErrorSink.ReportRuntimeTaskException("spot-message-follow", exception);
        }
        finally
        {
            admission.Dispose();
        }
    }

    private void TrySendMessageFollowNotification(
        ZLinkSpotMessageFollow messageFollow,
        RoutingId? sourceNodeRid,
        ulong replyRouteId,
        MeshOperationId operationId,
        byte hopCount
    )
    {
        var fence = new ZLinkMessageFollowFence(
            ZLinkMessageFollowObjectKind.Spot,
            SpotId,
            SpotId,
            NodeRid,
            messageFollow.TargetNodeRid,
            ObjectGeneration,
            messageFollow.ObjectGeneration,
            SourceNodeLifecycleGeneration,
            messageFollow.TargetNodeGeneration,
            messageFollow.SourceAuthorityOwnerGeneration,
            messageFollow.TargetAuthorityOwnerGeneration,
            checked((ulong)messageFollow.SourceOwner.LeaseGeneration),
            checked((ulong)messageFollow.TargetOwner.LeaseGeneration)
        );
        if (!messageFollow.TryBeginMessageFollowNotice(fence))
            return;
        if (
            sourceNodeRid is not { } source
            || source.IsEmpty
            || operationId == default
            || hopCount is 0 or > ZLinkServiceWireCodec.MessageFollowMaximumHopCount
        )
        {
            messageFollow.AbortMessageFollowNotice(fence);
            return;
        }

        try
        {
            var admission = messageFollow.AdmissionSnapshot();
            var record = new ZLinkServiceWireCodec.MessageFollowRecord(
                new ZLinkServiceWireCodec.MessageFollowRoute(
                    ZLinkServiceWireCodec.MessageFollowSpotKind,
                    SpotId,
                    ObjectGeneration,
                    NodeRid,
                    SourceNodeLifecycleGeneration,
                    messageFollow.SourceAuthorityOwnerGeneration,
                    checked((ulong)messageFollow.SourceOwner.LeaseGeneration)
                ),
                new ZLinkServiceWireCodec.MessageFollowRoute(
                    ZLinkServiceWireCodec.MessageFollowSpotKind,
                    SpotId,
                    ObjectGeneration,
                    messageFollow.TargetNodeRid,
                    messageFollow.TargetNodeGeneration,
                    messageFollow.TargetAuthorityOwnerGeneration,
                    checked((ulong)messageFollow.TargetOwner.LeaseGeneration)
                ),
                hopCount,
                (uint)admission.Records,
                (uint)Math.Min(admission.Bytes, uint.MaxValue),
                operationId,
                replyRouteId
            );
            var node = _runtime.GetMeshNodeRuntime(MeshName).Node;
            if (
                node is not IZLinkBackendMessageFollowNotifications sender
                || !sender.TrySendMessageFollowNotification(source, record)
            )
                messageFollow.AbortMessageFollowNotice(fence);
            else
                messageFollow.MarkMessageFollowNoticeSent(fence);
        }
        catch (Exception exception)
            when (exception
                    is InvalidOperationException
                        or ZlinkException
                        or ZLinkFrameworkException
            )
        {
            messageFollow.AbortMessageFollowNotice(fence);
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"spot message follow notification failed: {exception.Message}"
            );
        }
    }

    private bool TryHoldForMessageFollow(ZLinkBackendRouteReceived received, long encodedBytes)
    {
        var held = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (Volatile.Read(ref _messageFollow) is null)
                {
                    if (!_holdIngressForMessageFollow)
                        return false;
                    _messageFollowPending.Enqueue(
                        new PendingMessageFollowRoute(received, encodedBytes)
                    );
                    _messageFollowPendingBytes = checked(_messageFollowPendingBytes + encodedBytes);
                    return true;
                }
                return false;
            })
        );

        if (held)
            return true;

        return HandleMessageFollow(received);
    }

    internal bool HandleMessageFollow(ZLinkBackendRouteReceived received)
    {
        switch (TryMessageFollow(received))
        {
            case ZLinkSpotMessageFollowResult.Followed:
                return true;
            case ZLinkSpotMessageFollowResult.StaleRejected:
                ZLinkSpotActivationDispatcher.RejectApplicationRouteForStaleMessageFollow(
                    received,
                    ChannelName,
                    _runtime
                );
                return true;
            case ZLinkSpotMessageFollowResult.Full:
                ZLinkSpotActivationDispatcher.RejectApplicationRouteForRelocation(
                    received,
                    ChannelName,
                    _runtime
                );
                return true;
            case ZLinkSpotMessageFollowResult.NotApplicable:
                return false;
            default:
                throw new InvalidOperationException("Unknown Spot Message Follow result.");
        }
    }

    private void RelayPendingMessageFollowRoutes()
    {
        var pending = TakePendingMessageFollowRoutes();

        foreach (var route in pending)
            if (!HandleMessageFollow(route.Received))
                ZLinkSpotActivationDispatcher.RejectApplicationRouteForRelocation(
                    route.Received,
                    ChannelName,
                    _runtime
                );
    }

    private void ResumePendingMessageFollowRoutes()
    {
        var pending = TakePendingMessageFollowRoutes();

        foreach (var route in pending)
            AwaitStateLane(AdmitNativeRouteAsync(route.Received));
    }

    private void RejectPendingMessageFollowRoutes()
    {
        var pending = TakePendingMessageFollowRoutes();

        foreach (var route in pending)
            ZLinkSpotActivationDispatcher.RejectApplicationRouteForRelocation(
                route.Received,
                ChannelName,
                _runtime
            );
    }

    private async ValueTask DisposePendingMessageFollowRoutesAsync()
    {
        var pending = await _lane
            .RunAsync(TakePendingMessageFollowRoutesOnLane)
            .ConfigureAwait(false);
        foreach (var route in pending)
            route.Received.Dispose();
    }

    internal static bool SubmitSpotMessageFollowRequest(
        ZLinkBackendRouteReceived received,
        ZLinkSpotMessageFollow.AdmissionLease admission,
        Func<ZLinkBackendTerminalRequestCallback, bool> submit
    )
    {
        ArgumentNullException.ThrowIfNull(received);
        ArgumentNullException.ThrowIfNull(admission);
        ArgumentNullException.ThrowIfNull(submit);
        try
        {
            var accepted = submit(
                (result, failureErrno, parts) =>
                {
                    try
                    {
                        if (
                            RemainingRequestTimeout(received, DateTimeOffset.UtcNow)
                            != TimeSpan.Zero
                        )
                        {
                            if (result == RequestResult.Ok)
                                _ = received.Reply(parts);
                            else
                                _ = received.TryReplyTerminal(
                                    result,
                                    (uint)Math.Max(failureErrno, 0),
                                    out _
                                );
                        }
                    }
                    finally
                    {
                        ZLinkMessageParts.DisposeAll(parts);
                        received.Dispose();
                        admission.Dispose();
                    }
                }
            );
            if (accepted)
                return true;
            admission.Dispose();
            return false;
        }
        catch
        {
            received.Dispose();
            admission.Dispose();
            throw;
        }
    }

    internal static TimeSpan? RemainingRequestTimeout(
        ZLinkBackendRouteReceived received,
        DateTimeOffset now
    )
    {
        ArgumentNullException.ThrowIfNull(received);
        if (received.DeadlineUnixMs == 0)
            return null;
        var remainingMilliseconds =
            checked((long)received.DeadlineUnixMs) - now.ToUnixTimeMilliseconds();
        return remainingMilliseconds <= 0
            ? TimeSpan.Zero
            : TimeSpan.FromMilliseconds(remainingMilliseconds);
    }

    internal async ValueTask<ZLinkSpotRelocationSeal?> TrySealRelocationAsync()
    {
        var logicalTimers = _timers.FreezeRelocation();
        if (await _serial.TrySealRelocationAsync().ConfigureAwait(false) is { } queueSeal)
            return new ZLinkSpotRelocationSeal(queueSeal, logicalTimers, []);
        _timers.Resume();
        return null;
    }

    internal async ValueTask<ZLinkSpotRelocationSeal?> TrySealPerActorShellRelocationAsync()
    {
        if (ExecutionMode != ZLinkUserSpotExecutionMode.PerActor)
            return null;
        var logicalTimers = _timers.FreezeRelocation();
        if (
            await _serial.TrySealPerActorShellRelocationAsync().ConfigureAwait(false) is
            { } queueSeal
        )
            return new ZLinkSpotRelocationSeal(queueSeal, logicalTimers, []);
        _timers.Resume();
        return null;
    }

    internal async ValueTask<bool> AbortRelocationAsync(ZLinkSpotRelocationSeal seal)
    {
        ArgumentNullException.ThrowIfNull(seal);
        if (!await _serial.TryAbortRelocationAsync(seal.QueueSeal).ConfigureAwait(false))
            return false;
        ResumePendingMessageFollowRoutes();
        _timers.Resume();
        return true;
    }

    internal void MarkRelocationTerminalWithUnrestoredWork(ZLinkSpotRelocationSeal seal)
    {
        ArgumentNullException.ThrowIfNull(seal);
        _serial.MarkRelocationTerminalWithUnrestoredWork(seal.QueueSeal);
    }

    internal async ValueTask<bool> OpenRelocationTargetAdmissionAsync(
        ZLinkSpotRelocationSeal seal,
        Action reserveBeforeApplicationAdmission,
        Func<ValueTask> recordDispatchOpening
    )
    {
        ArgumentNullException.ThrowIfNull(seal);
        ArgumentNullException.ThrowIfNull(reserveBeforeApplicationAdmission);
        if (
            !await _serial
                .TryOpenRelocationAfterMessageFollowAsync(
                    seal.QueueSeal,
                    reserveBeforeApplicationAdmission,
                    recordDispatchOpening
                )
                .ConfigureAwait(false)
        )
            return false;
        ResumePendingMessageFollowRoutes();
        _timers.Resume();
        return true;
    }

    internal ValueTask<(
        bool Succeeded,
        IReadOnlyList<ZLinkAcceptedWorkRecord> Held
    )> CommitRelocationAsync(ZLinkSpotRelocationSeal seal, bool preserveActorExecution = false)
    {
        ArgumentNullException.ThrowIfNull(seal);
        return _serial.TryCommitRelocationAsync(seal.QueueSeal, preserveActorExecution);
    }

    internal async ValueTask<(
        bool Succeeded,
        IReadOnlyList<ZLinkAcceptedWorkRecord> Held
    )> FreezeRelocationIngressAsync(ZLinkSpotRelocationSeal seal)
    {
        ArgumentNullException.ThrowIfNull(seal);
        await _lane.RunAsync(() => _holdIngressForMessageFollow = true).ConfigureAwait(false);
        var result = await _serial
            .TryFreezeRelocationIngressAsync(seal.QueueSeal)
            .ConfigureAwait(false);
        if (!result.Succeeded)
            await _lane.RunAsync(() => _holdIngressForMessageFollow = false).ConfigureAwait(false);
        return result;
    }

    private PendingMessageFollowRoute[] TakePendingMessageFollowRoutes() =>
        AwaitStateLane(_lane.RunAsync(TakePendingMessageFollowRoutesOnLane));

    private PendingMessageFollowRoute[] TakePendingMessageFollowRoutesOnLane()
    {
        _holdIngressForMessageFollow = false;
        var pending = _messageFollowPending.ToArray();
        _messageFollowPending.Clear();
        _messageFollowPendingBytes = 0;
        return pending;
    }

    internal ValueTask RestoreLogicalTimersAsync(
        IReadOnlyList<ZLinkRelocationLogicalTimer> logicalTimers
    )
    {
        _timers.RestoreRelocation(
            logicalTimers,
            Spot.GetType(),
            StopToken,
            DispatchTimerAsync,
            PublishTimerFailureAsync
        );
        return ValueTask.CompletedTask;
    }

    internal ValueTask<Task> AdmitRelocationReplayAsync(
        ZLinkSpotRelocationReplay replay,
        ZLinkSpotRelocationSeal admissionSeal,
        Func<byte[][]?, CancellationToken, ValueTask> complete,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return replay switch
        {
            ZLinkSpotRelocationReplay.Publish publish => AdmitPublishReplayAsync(
                publish,
                admissionSeal
            ),
            ZLinkSpotRelocationReplay.Route route => AdmitRouteReplayAsync(
                route,
                admissionSeal,
                complete
            ),
            _ => throw new InvalidOperationException("Unknown Spot relocation replay."),
        };
    }

    private async ValueTask<Task> AdmitPublishReplayAsync(
        ZLinkSpotRelocationReplay.Publish publish,
        ZLinkSpotRelocationSeal admissionSeal
    )
    {
        var message = new ZLinkBackendSubscribeMessage(
            publish.Message.ChannelName,
            publish.Message.Topic,
            ZLinkRawRouterServicePort.CreateMessages(publish.Parts),
            ZLinkMeshMetadataCodec.ProjectWireMetadata(publish.Message.Metadata)
        );
        var terminal = await ImportReplayAsync(
                publish.Job,
                admissionSeal,
                message,
                (activation, token) =>
                    activation._dispatcher.DispatchSubscriptionAsync(message, token)
            )
            .ConfigureAwait(false);
        // A publish has no caller. The Spot queue already reported its failure, as it does for a
        // publish received from the mesh, so only the end of the turn reaches the relocation.
        return ObserveTurnEndAsync(terminal);

        static async Task ObserveTurnEndAsync(Task turn) =>
            await turn.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    private ValueTask<Task> AdmitRouteReplayAsync(
        ZLinkSpotRelocationReplay.Route route,
        ZLinkSpotRelocationSeal admissionSeal,
        Func<byte[][]?, CancellationToken, ValueTask> complete
    )
    {
        var journal = route.Journal;
        byte[][]? capturedReply = null;
        Func<IReadOnlyList<Message>, SubmitResult>? reply = null;
        if (journal.ReplyRouteId != 0)
        {
            reply = replyParts =>
            {
                capturedReply = replyParts.Select(static part => part.ToArray()).ToArray();
                return SubmitResult.Ok;
            };
        }
        var received = new ZLinkBackendRouteReceived(
            ZLinkRawRouterServicePort.CreateMessages(journal.Parts),
            journal.SourceNodeRid,
            journal.SpotId,
            journal.RequestSequence,
            reply,
            wireMetadata: journal.Metadata,
            operationId: journal.OperationId,
            targetNodeGeneration: journal.TargetNodeGeneration,
            authorityOwnerGeneration: journal.AuthorityOwnerGeneration,
            ownerLeaseGeneration: journal.OwnerLeaseGeneration,
            messageFollowHopCount: journal.MessageFollowHopCount,
            sourceNodeGeneration: journal.SourceNodeGeneration,
            requestSource: journal.RequestSource,
            instanceIntent: journal.InstanceIntent
        );
        return ImportReplayAsync(
            route.Job,
            admissionSeal,
            received,
            async (activation, token) =>
            {
                await activation
                    ._dispatcher.DispatchRouteAsync(received, token)
                    .ConfigureAwait(false);
                await complete(capturedReply, token).ConfigureAwait(false);
            }
        );
    }

    private async ValueTask<Task> ImportReplayAsync(
        ZLinkRelocationQueuedJob job,
        ZLinkSpotRelocationSeal admissionSeal,
        IDisposable received,
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> dispatch
    )
    {
        try
        {
            return await _serial
                .ImportAcceptedRelocationAsync(
                    admissionSeal.QueueSeal,
                    job,
                    async (activation, token) =>
                    {
                        using (received)
                            await dispatch(activation, token).ConfigureAwait(false);
                    },
                    received.Dispose
                )
                .ConfigureAwait(false);
        }
        catch
        {
            received.Dispose();
            throw;
        }
    }

    private async ValueTask<bool> DispatchTimerAsync(
        ZLinkSpotTimerDescriptor descriptor,
        ZLinkTimerTick tick,
        ZLinkTimerTurn runInTurnAsync,
        CancellationToken cancellationToken
    )
    {
        var operationAdmission = (
            await _runtime
                .TryAdmitInboundOperationAsync(countAsRequest: false)
                .ConfigureAwait(false)
        ).EnterInbound();
        if (!operationAdmission.Accepted)
        {
            // Admission may close temporarily or for lifecycle cleanup. A false
            // result keeps the exact tick pending under the timer's existing
            // schedule; the lifecycle boundary owns freezing and disposal.
            return false;
        }
        var delivered = false;
        using (operationAdmission.Lease)
            await _serial
                .ExecuteTimerAsync(
                    descriptor.Name,
                    async (activation, _, ct) =>
                        delivered = await runInTurnAsync(
                                innerCt => activation.InvokeTimerAsync(descriptor, tick, innerCt),
                                ct
                            )
                            .ConfigureAwait(false),
                    0,
                    cancellationToken
                )
                .ConfigureAwait(false);
        return delivered;
    }

    internal async ValueTask<ZLinkSpotRelocationApplicationState> CaptureRelocationApplicationStateAsync(
        CancellationToken cancellationToken
    )
    {
        ZLinkSpotRelocationApplicationState? captured = null;
        await _serial
            .ExecuteLifecycleAsync(
                async (activation, ct) =>
                {
                    var spotRegistration = activation.ResolveSpotRelocationRegistration();
                    var spotState = await activation
                        .CaptureInstanceAsync(spotRegistration, activation.Spot, ct)
                        .ConfigureAwait(false);
                    var actorStates = await activation
                        .CaptureActorStatesAsync(
                            activation._actors.Snapshot(),
                            includedActorIds: null,
                            ct
                        )
                        .ConfigureAwait(false);
                    captured = new ZLinkSpotRelocationApplicationState(spotState, actorStates);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        return captured
            ?? throw new InvalidOperationException("SPOT relocation capture did not complete.");
    }

    internal async ValueTask<ZLinkSpotRelocationApplicationState> CaptureSealedRelocationApplicationStateAsync(
        ZLinkSpotRelocationSeal seal,
        IReadOnlySet<string>? includedActorIds,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(seal);
        ZLinkSpotRelocationApplicationState? captured = null;
        await _serial
            .ExecuteSealedRelocationAsync(
                seal.QueueSeal,
                async (activation, ct) =>
                {
                    var spotRegistration = activation.ResolveSpotRelocationRegistration();
                    var spotState = await activation
                        .CaptureInstanceAsync(spotRegistration, activation.Spot, ct)
                        .ConfigureAwait(false);
                    var actorStates = await activation
                        .CaptureActorStatesAsync(
                            activation._actors.Snapshot(),
                            includedActorIds,
                            ct
                        )
                        .ConfigureAwait(false);
                    captured = new ZLinkSpotRelocationApplicationState(spotState, actorStates);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        return captured
            ?? throw new InvalidOperationException("SPOT relocation capture did not complete.");
    }

    private async ValueTask<
        IReadOnlyDictionary<ZLinkActorId, ReadOnlyMemory<byte>>
    > CaptureActorStatesAsync(
        IReadOnlyList<IZLinkActor> actors,
        IReadOnlySet<string>? includedActorIds,
        CancellationToken cancellationToken
    )
    {
        var selected = actors
            .Where(actor =>
                includedActorIds is null || includedActorIds.Contains(actor.Context.ActorId)
            )
            .ToArray();
        var captured = new Dictionary<ZLinkActorId, ReadOnlyMemory<byte>>();
        for (
            var first = 0;
            first < selected.Length;
            first += MaxConcurrentRelocationAdapterCallbacks
        )
        {
            var count = Math.Min(MaxConcurrentRelocationAdapterCallbacks, selected.Length - first);
            var batch = await Task.WhenAll(
                    selected
                        .Skip(first)
                        .Take(count)
                        .Select(async actor => new KeyValuePair<ZLinkActorId, ReadOnlyMemory<byte>>(
                            ZLinkActorId.FromBoundary(actor.Context.ActorId, nameof(actor)),
                            await CaptureInstanceAsync(
                                    ResolveActorRelocationRegistration(actor),
                                    actor,
                                    cancellationToken
                                )
                                .ConfigureAwait(false)
                        ))
                )
                .ConfigureAwait(false);
            foreach (var state in batch)
                captured.Add(state.Key, state.Value);
        }
        return captured;
    }

    /// <summary>
    /// Restores the Spot's own instance state. A restore failure is
    /// unconditionally reported as InternalFailure — DataLost stays
    /// reserved for verified checksum/assembly/digest integrity failures.
    /// </summary>
    internal ValueTask RestoreSpotRelocationStateAsync(
        ReadOnlyMemory<byte> state,
        CancellationToken cancellationToken
    ) =>
        _serial.ExecuteLifecycleAsync(
            async (activation, ct) =>
            {
                var registration = activation.ResolveSpotRelocationRegistration();
                try
                {
                    await activation
                        .RestoreInstanceAsync(registration, activation.Spot, state, ct)
                        .ConfigureAwait(false);
                }
                catch (ZLinkFrameworkException)
                {
                    //  An already-classified cause (e.g. a verified
                    //  checksum/assembly integrity failure, which stays
                    //  DataLost) keeps its own classification rather than
                    //  being folded into InternalFailure below.
                    throw;
                }
                catch (Exception restoreFailure)
                {
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.InternalFailure,
                        $"SPOT '{activation.SpotId}' relocation restore "
                            + "failed: "
                            + restoreFailure.Message,
                        innerException: restoreFailure
                    );
                }
            },
            cancellationToken
        );

    private ZLinkObjectRelocationRegistration ResolveSpotRelocationRegistration()
    {
        var node = _runtime.Registration.SpotNodes[SpotNodeName];
        var matches = node
            .SpotRelocations.Values.Concat(node.InstanceSpotRelocations.Values)
            .Where(registration => registration.InstanceType == Spot.GetType())
            .Distinct()
            .ToArray();
        return matches.Length switch
        {
            1 => matches[0],
            0 => throw new ZLinkConfigurationException(
                $"Relocation policy for SPOT '{Spot.GetType()}' is not registered."
            ),
            _ => throw new ZLinkConfigurationException(
                $"Relocation policy for SPOT '{Spot.GetType()}' is ambiguous."
            ),
        };
    }

    internal ZLinkObjectRelocationRegistration ResolveSpotRelocationRegistrationForRetire() =>
        ResolveSpotRelocationRegistration();

    internal string ResolveStableTypeForRetire()
    {
        var node = _runtime.Registration.SpotNodes[SpotNodeName];
        var matches = node
            .SpotRelocations.Concat(node.InstanceSpotRelocations)
            .Where(entry => entry.Value.InstanceType == Spot.GetType())
            .Select(static entry => entry.Key)
            .Distinct(StringComparer.Ordinal)
            .ToArray();
        return matches.Length == 1
            ? matches[0]
            : throw new ZLinkConfigurationException(
                $"Relocation stable type for SPOT '{Spot.GetType()}' is not unique."
            );
    }

    internal async ValueTask<ZLinkSpotRetireInventory> CreateRetireInventoryAsync(
        bool instanceSpot,
        bool preflight,
        CancellationToken cancellationToken
    )
    {
        var perActorShell = !instanceSpot && ExecutionMode == ZLinkUserSpotExecutionMode.PerActor;
        var stableType = ResolveStableTypeForRetire();
        var capabilities = new List<ZLinkObjectCapability>
        {
            CreateRetireCapability(
                instanceSpot
                    ? ZLinkPlacementObjectKind.InstanceSpot
                    : ZLinkPlacementObjectKind.UserSpot,
                stableType,
                ResolveSpotRelocationRegistration()
            ),
        };
        var members = _actors.Snapshot();
        var actorIds = new List<string>(members.Count);
        foreach (var actor in members)
        {
            var actorId = actor.Context.ActorId;
            if (!_runtime.TryGetActorState(actorId, out var state))
                continue;
            if (
                !preflight
                && !perActorShell
                && await state
                    .WaitForRelocationDecisionAsync(cancellationToken)
                    .ConfigureAwait(false) == ZLinkRelocationEligibility.Skip
            )
                continue;

            var actorType = await state
                .ExecuteLockedAsync(
                    () =>
                        ReferenceEquals(state.Actor, actor)
                        && ReferenceEquals(state.LiveActivation, this)
                            ? state.ActorType
                                ?? throw new ZLinkConfigurationException(
                                    $"Relocation stable type for Actor '{actorId}' is not registered."
                                )
                            : null,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (actorType is null)
                continue;
            actorIds.Add(actorId);
            capabilities.Add(
                CreateRetireCapability(
                    ZLinkPlacementObjectKind.Actor,
                    actorType,
                    ResolveActorRelocationRegistration(actor, actorType)
                )
            );
        }
        return new ZLinkSpotRetireInventory(
            MeshName,
            NodeRid,
            SourceNodeLifecycleGeneration,
            SourceOwnerToken,
            SpotId,
            stableType,
            Spot.GetType(),
            instanceSpot,
            perActorShell,
            ObjectGeneration,
            actorIds,
            capabilities
                .DistinctBy(static capability => (capability.ObjectKind, capability.StableType))
                .ToArray()
        );
    }

    private static ZLinkObjectCapability CreateRetireCapability(
        ZLinkPlacementObjectKind kind,
        string stableType,
        ZLinkObjectRelocationRegistration registration
    ) =>
        new(
            kind,
            stableType,
            registration.PolicyKind switch
            {
                ZLinkObjectRelocationRegistration.DisabledPolicy =>
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                ZLinkObjectRelocationRegistration.RecreatePolicy =>
                    ZLinkObjectMaintenancePolicyKind.Recreate,
                ZLinkObjectRelocationRegistration.SnapshotPolicy =>
                    ZLinkObjectMaintenancePolicyKind.Snapshot,
                _ => throw new ZLinkConfigurationException(
                    $"Unknown relocation policy kind '{registration.PolicyKind}'."
                ),
            },
            registration.AdapterType is not null,
            0
        );

    private ZLinkObjectRelocationRegistration ResolveActorRelocationRegistration(
        IZLinkActor actor,
        string? actorType = null
    )
    {
        var node = _runtime.Registration.SpotNodes[SpotNodeName];
        if (actorType is null && _runtime.TryGetActorState(actor.Context.ActorId, out var state))
            actorType = state.ActorType;
        if (
            actorType is not null
            && node.ActorRelocations.TryGetValue(actorType, out var registered)
        )
            return registered;
        var matches = node
            .ActorRelocations.Values.Where(registration =>
                registration.InstanceType == actor.GetType()
            )
            .Distinct()
            .ToArray();
        return matches.Length switch
        {
            1 => matches[0],
            0 => throw new ZLinkConfigurationException(
                $"Relocation policy for Actor '{actor.GetType()}' is not registered."
            ),
            _ => throw new ZLinkConfigurationException(
                $"Relocation policy for Actor '{actor.GetType()}' is ambiguous."
            ),
        };
    }

    private async ValueTask<byte[]> CaptureInstanceAsync(
        ZLinkObjectRelocationRegistration registration,
        object instance,
        CancellationToken cancellationToken
    )
    {
        return registration.PolicyKind switch
        {
            ZLinkObjectRelocationRegistration.DisabledPolicy => throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                $"Relocation is disabled for '{registration.InstanceType}'."
            ),
            ZLinkObjectRelocationRegistration.RecreatePolicy => [],
            ZLinkObjectRelocationRegistration.SnapshotPolicy
                when registration.AdapterInvoker is { } invoker => await invoker
                .CaptureAsync(_scope.ServiceProvider, instance, cancellationToken)
                .ConfigureAwait(false),
            _ => throw new ZLinkConfigurationException(
                $"Relocation adapter for '{registration.InstanceType}' is not registered."
            ),
        };
    }

    private async ValueTask RestoreInstanceAsync(
        ZLinkObjectRelocationRegistration registration,
        object instance,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken
    )
    {
        switch (registration.PolicyKind)
        {
            case ZLinkObjectRelocationRegistration.RecreatePolicy:
                if (!payload.IsEmpty)
                    throw new InvalidDataException(
                        $"Recreate relocation state for '{registration.InstanceType}' must be empty."
                    );
                return;
            case ZLinkObjectRelocationRegistration.SnapshotPolicy
                when registration.AdapterInvoker is { } invoker:
                await invoker
                    .RestoreAsync(_scope.ServiceProvider, instance, payload, cancellationToken)
                    .ConfigureAwait(false);
                return;
            case ZLinkObjectRelocationRegistration.DisabledPolicy:
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    $"Relocation is disabled for '{registration.InstanceType}'."
                );
            default:
                throw new ZLinkConfigurationException(
                    $"Relocation adapter for '{registration.InstanceType}' is not registered."
                );
        }
    }

    private ValueTask PublishTimerFailureAsync(
        ZLinkSpotTimerDescriptor descriptor,
        ZLinkTimerTick tick,
        Exception exception,
        bool stopped,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        _runtime.ReportTimerFailure(
            SpotNodeName,
            SpotId,
            false,
            descriptor.Name,
            descriptor.HandlerType,
            tick,
            exception,
            stopped
        );
        return ValueTask.CompletedTask;
    }

    private static T RegisterWithoutSynchronizationContext<T>(Func<T> action)
    {
        var previous = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(null);
        try
        {
            return action();
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
        }
    }

    private sealed class SpotCreateCallState(ZLinkMessage request, bool durableCreation)
    {
        public ZLinkMessage Request { get; } = request;

        public bool DurableCreation { get; } = durableCreation;
        public ZLinkSpotCreateResponse Response { get; set; }
    }

    private sealed record PendingMessageFollowRoute(
        ZLinkBackendRouteReceived Received,
        long EncodedBytes
    );
}
