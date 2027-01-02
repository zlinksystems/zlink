using System.Collections.Concurrent;
using System.Diagnostics;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using MeshPending = Zlink.Framework.Runtime.Execution.ZLinkProcessExecutionPool.MeshPending;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using RouteBatch = Zlink.Framework.Runtime.Execution.ZLinkProcessExecutionPool.RouteBatch;

namespace Zlink.Framework.Runtime.Backend.DotNet;

// The process pool schedules turns of the existing node/owner mailboxes.
// Domain readiness is the wake reservation, and async claims retain their
// batches while the physical worker returns to the common capacity.
internal sealed class ZLinkMeshDispatchPump : IAsyncDisposable
{
    private const int ReadyOwnersPerBatch = 1;

    internal static int ApplicationWorkerCount => ZLinkProcessExecutionPool.ApplicationWorkerCount;

    private readonly IMeshNode _node;
    private readonly ZLinkMeshCompletionTable _completions;
    private readonly ZLinkApplicationJobQueue? _applicationJobQueue;
    private readonly ConcurrentDictionary<ZLinkSpotId, SpotDispatchState> _spots = new();
    private readonly ConcurrentDictionary<
        (RoutingId NodeRid, ulong NodeGeneration),
        ZLinkServiceWireCodec.RequestSourceFence
    > _requestSources = new();
    private IZLinkBackendRequestSourceAcceptance? _requestSourceAcceptance;
    private Func<string, ZLinkActorBoundSession?>? _boundSessionLookup;
    private RoutingId _localNodeRid;

    private Func<
        IReadOnlyList<ZLinkBackendRouteReceived>,
        CancellationToken,
        ValueTask
    >? _nodeRouteHandler;
    private ZLinkRuntimeTaskRunner? _applicationTaskRunner;
    private readonly ZLinkStateLane _lane = new();
    private ZLinkProcessExecutionPool.ApplicationSource? _applicationSource;
    private ZLinkRuntimeTaskRunner.ExecutionLease? _sourceExecution;
    private CancellationTokenSource? _stop;
    private int _pendingReadyDomains;
    private bool _started;
    private bool _disposed;

    public ZLinkMeshDispatchPump(
        IMeshNode node,
        ZLinkMeshCompletionTable completions,
        ZLinkApplicationJobQueue? applicationJobQueue = null
    )
    {
        _node = node;
        _completions = completions;
        _applicationJobQueue = applicationJobQueue;
    }

    internal void ObserveRequestSourceFence(ZLinkServiceWireCodec.RequestSourceFence source)
    {
        if (
            source.NodeRid.IsEmpty
            || source.NodeGeneration == 0
            || string.IsNullOrWhiteSpace(source.OwnerId)
            || source.LeaseGeneration == 0
        )
            throw new ArgumentOutOfRangeException(nameof(source));
        foreach (var key in _requestSources.Keys)
            if (key.NodeRid == source.NodeRid && key.NodeGeneration != source.NodeGeneration)
                _requestSources.TryRemove(key, out _);
        _requestSources[(source.NodeRid, source.NodeGeneration)] = source;
    }

    internal ZLinkServiceWireCodec.RequestSourceFence? ResolveRequestSourceFence(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration
    ) =>
        Volatile.Read(ref _requestSourceAcceptance) is { UsesRememberedPeerOwners: true } acceptance
            ? acceptance.TryGetRemembered(sourceNodeRid, sourceNodeGeneration)
        : _requestSources.TryGetValue((sourceNodeRid, sourceNodeGeneration), out var source)
            ? source
        : null;

    internal bool HasRequestSourceAcceptance =>
        Volatile.Read(ref _requestSourceAcceptance) is not null;

    internal void SetRequestSourceAcceptance(IZLinkBackendRequestSourceAcceptance acceptance) =>
        Volatile.Write(ref _requestSourceAcceptance, acceptance);

    internal void SetBoundSessionLookup(
        Func<string, ZLinkActorBoundSession?> lookup,
        RoutingId localNodeRid = default
    )
    {
        _localNodeRid = localNodeRid;
        Volatile.Write(ref _boundSessionLookup, lookup);
    }

    // Location runtime §4.1 and §9.3: the first accepting owner uses the remembered verified
    // source owner values without reading the Store, or validates the peer once when absent.
    internal ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptRequestSourceAsync(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        CancellationToken cancellationToken
    )
    {
        var acceptance = Volatile.Read(ref _requestSourceAcceptance);
        if (acceptance is { UsesRememberedPeerOwners: true })
            return acceptance.AcceptAsync(
                null,
                sourceNodeRid,
                sourceNodeGeneration,
                cancellationToken
            );
        var polled = _requestSources.TryGetValue(
            (sourceNodeRid, sourceNodeGeneration),
            out var cached
        )
            ? cached
            : (ZLinkServiceWireCodec.RequestSourceFence?)null;
        return acceptance is null
            ? ValueTask.FromResult(polled)
            : ValidateRequestSourceAsync(
                acceptance,
                polled,
                sourceNodeRid,
                sourceNodeGeneration,
                cancellationToken
            );
    }

    private async ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> ValidateRequestSourceAsync(
        IZLinkBackendRequestSourceAcceptance acceptance,
        ZLinkServiceWireCodec.RequestSourceFence? polled,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        CancellationToken cancellationToken
    )
    {
        var accepted = await acceptance
            .AcceptAsync(polled, sourceNodeRid, sourceNodeGeneration, cancellationToken)
            .ConfigureAwait(false);
        if (polled is null && accepted is { } read)
            ObserveRequestSourceFence(read);
        return accepted;
    }

    internal void CancelApplicationWork() => _stop?.Cancel();

    public void EnsureStarted()
    {
        AwaitStateLane(_lane.RunAsync(EnsureStartedOnLane));
    }

    private void EnsureStartedOnLane()
    {
        if (_started || _disposed)
            return;
        _started = true;
        _stop = CancellationTokenSource.CreateLinkedTokenSource(
            _applicationTaskRunner?.ShutdownToken ?? CancellationToken.None
        );
        _node.SetReadyHandler(OnReady);
        _applicationSource = ZLinkProcessExecutionPool.CreateApplicationSource(
            worker =>
                _applicationTaskRunner is { } runner
                    ? runner.RunSourceTurn(
                        _sourceExecution!,
                        static (state, _) =>
                            state.Pump.RunTurn(state.Worker, state.Pump._stop!.Token),
                        (Pump: this, Worker: worker)
                    )
                    : RunTurn(worker, _stop.Token),
            ReportWorkerFailure,
            maximumConcurrentTurns: ApplicationWorkerCount,
            owner: _applicationTaskRunner?.ErrorSink,
            name: "mesh"
        );
        if (_applicationTaskRunner is { } taskRunner)
            _sourceExecution = taskRunner.RegisterSource(
                "mesh-application-source",
                _applicationSource
            );
        _applicationSource.StopOnCancellation(_stop.Token);
        if (Volatile.Read(ref _pendingReadyDomains) != 0)
            _applicationSource.Signal();
    }

    // Registers (or retrieves) the per-spot dispatch state. Replacing a different
    // live target installs an independent state so the previous owner's cleanup
    // cannot remove or mutate the replacement.
    public SpotDispatchState RegisterSpot(string spotId, ZLinkManagedSpot? target = null)
    {
        var key = ZLinkSpotId.FromBoundary(spotId, nameof(spotId));
        SpotDispatchState? retired = null;
        var state = AwaitStateLane(
            _lane.RunAsync(() => RegisterSpotOnLane(key, target, out retired))
        );
        if (retired is not null)
        {
            var failures = new ZLinkFailureCollector();
            DrainRoutes(retired, failures);
            failures.ThrowIfAny();
        }
        return state;
    }

    private SpotDispatchState RegisterSpotOnLane(
        ZLinkSpotId spotId,
        ZLinkManagedSpot? target,
        out SpotDispatchState? retired
    )
    {
        retired = null;
        if (target is { IsActive: false })
            return new SpotDispatchState(target);

        if (!_spots.TryGetValue(spotId, out var state))
        {
            state = new SpotDispatchState(target, spotId);
            _spots[spotId] = state;
            return state;
        }
        if (target is null || ReferenceEquals(state.Target, target))
            return state;
        if (state.Target is null)
        {
            lock (state)
                state.Target = target;
            return state;
        }
        var replacement = new SpotDispatchState(target, spotId);
        lock (state)
        {
            state.RegisteredId = default;
            _spots[spotId] = replacement;
        }
        if (state.DispatchHandler is null)
            retired = state;
        return replacement;
    }

    internal void RekeySpot(string previousSpotId, string currentSpotId, SpotDispatchState state)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(previousSpotId);
        ArgumentException.ThrowIfNullOrWhiteSpace(currentSpotId);
        ArgumentNullException.ThrowIfNull(state);
        var previous = ZLinkSpotId.FromBoundary(previousSpotId, nameof(previousSpotId));
        var current = ZLinkSpotId.FromBoundary(currentSpotId, nameof(currentSpotId));
        if (previous == current)
            return;

        AwaitStateLane(
            _lane.RunAsync(() =>
                RekeySpotOnLane(previous, current, previousSpotId, currentSpotId, state)
            )
        );
    }

    private void RekeySpotOnLane(
        ZLinkSpotId previous,
        ZLinkSpotId current,
        string previousSpotId,
        string currentSpotId,
        SpotDispatchState state
    )
    {
        if (
            !_spots.TryGetValue(previous, out var registered) || !ReferenceEquals(registered, state)
        )
            throw new InvalidOperationException(
                $"Spot dispatch state '{previousSpotId}' is not registered."
            );
        if (_spots.TryGetValue(current, out var existing) && !ReferenceEquals(existing, state))
            throw new InvalidOperationException(
                $"Spot dispatch state '{currentSpotId}' is already registered."
            );
        lock (state)
        {
            _spots.TryRemove(previous, out _);
            state.RegisteredId = current;
            _spots[current] = state;
        }
    }

    private bool RemoveSpotRegistrationOnLane(ZLinkSpotId spotId, SpotDispatchState state)
    {
        if (!_spots.TryGetValue(spotId, out var current) || !ReferenceEquals(current, state))
            return false;
        lock (state)
        {
            state.RegisteredId = default;
            return _spots.TryRemove(spotId, out _);
        }
    }

    internal async ValueTask UnregisterSpotAsync(string spotId, SpotDispatchState state)
    {
        var key = ZLinkSpotId.FromBoundary(spotId, nameof(spotId));
        await _lane.RunAsync(() => RemoveSpotRegistrationOnLane(key, state)).ConfigureAwait(false);
        var failures = new ZLinkFailureCollector();
        var pending = new MeshPending();
        if (!state.Routes.IsEmpty && state.DispatchHandler is not null)
            failures.Capture(() =>
                ObserveDispatchResult(
                    state.Raise(ZLinkBackendSpotDispatchEvent.RouteReadable),
                    pending
                )
            );
        foreach (var completion in pending)
            await failures.CaptureAsync(() => new ValueTask(completion)).ConfigureAwait(false);
        DrainRoutes(state, failures);
        while (state.Subscriptions.TryDequeue(out var subscription))
            failures.Capture(subscription.Dispose);
        while (state.ActorJoins.TryDequeue(out var join))
            failures.Capture(join.Dispose);
        while (state.Lifecycles.TryDequeue(out var lifecycle))
            failures.Capture(() => lifecycle.ApplicationJobAdmission?.Dispose());
        failures.ThrowIfAny();
    }

    private static void DrainRoutes(SpotDispatchState state, ZLinkFailureCollector failures)
    {
        while (state.Routes.TryDequeue(out var route))
        {
            if (state.DispatchHandler is null && state.Target is { } target)
                failures.Capture(() => RejectUnpublishedRoute(target, route));
            failures.Capture(route.Dispose);
        }
    }

    private static void RejectUnpublishedRoute(
        ZLinkManagedSpot target,
        ZLinkBackendRouteReceived route
    )
    {
        if (!route.CanReply)
        {
            if (route.SourceNodeRid is { } source)
                target.ReportDiscardedSend(source);
            return;
        }
        var failure = UnavailableSpot();
        if (route.TryReplyTerminal(failure.Result, (uint)failure.FailureCode, out var result))
            ZLinkSpotReplySubmitter.EnsureSubmitted(result);
    }

    private static (
        RequestResult Result,
        Protocol.ServiceWireV1.FrameworkErrorCode FailureCode
    ) UnavailableSpot() =>
        ZLinkRequestFailureMapper.TargetFailureReply(
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The target Spot is no longer available."
            )
        );

    public void SetDispatchHandler(
        string spotId,
        Func<
            ZLinkBackendSpotDispatchInfo,
            (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain)
        > handler,
        SpotDispatchState? expectedState = null
    )
    {
        var key = ZLinkSpotId.FromBoundary(spotId, nameof(spotId));
        var state = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                SpotDispatchState? registered;
                if (expectedState is not null)
                {
                    if (
                        !_spots.TryGetValue(key, out registered)
                        || !ReferenceEquals(registered, expectedState)
                    )
                        return null;
                }
                else
                {
                    registered = RegisterSpotOnLane(key, target: null, out _);
                }
                registered.DispatchHandler = handler;
                return registered;
            })
        );
        if (state is null)
            return;
        if (!state.Routes.IsEmpty || !state.Subscriptions.IsEmpty)
        {
            var runner =
                _applicationTaskRunner
                ?? throw new InvalidOperationException(
                    "Retained Spot ingress requires the existing application execution owner."
                );
            ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
                runner.TryRunDetached(
                    "mesh-spot-dispatch-registration",
                    async _ =>
                    {
                        var pending = new MeshPending();
                        if (!state.Routes.IsEmpty)
                            ObserveDispatchResult(
                                state.Raise(ZLinkBackendSpotDispatchEvent.RouteReadable),
                                pending
                            );
                        if (!state.Subscriptions.IsEmpty)
                            ObserveDispatchResult(
                                state.Raise(ZLinkBackendSpotDispatchEvent.SubscribeReadable),
                                pending
                            );
                        if (pending.Count != 0)
                            await Task.WhenAll(pending).ConfigureAwait(false);
                    }
                )
            );
        }
    }

    // Registers the node-level route/channel dispatch sink. Node-addressed
    // (NodeSend/NodeRequest) and channel-addressed (ChannelSend/ChannelRequest)
    // records are owned by the node (ready-record OwnerKind == Node) — their
    // source spot rid is the remote sender's, so they cannot key a local per-spot
    // queue. They are delivered to this single node-level consumer, which routes
    // them to the MeshNode builder's registered route/channel handlers.
    public void SetNodeRouteHandler(
        Func<IReadOnlyList<ZLinkBackendRouteReceived>, CancellationToken, ValueTask> handler,
        ZLinkRuntimeTaskRunner? taskRunner = null
    )
    {
        _nodeRouteHandler = handler;
        _applicationTaskRunner = taskRunner;
    }

    private MeshReadyDomains OnReady(MeshReadyDomains readyDomains)
    {
        SignalReady(readyDomains);
        return readyDomains;
    }

    private void SignalReady(MeshReadyDomains readyDomains)
    {
        if (readyDomains == MeshReadyDomains.None || Volatile.Read(ref _disposed))
            return;
        // The pending-domain mask is also the wake reservation. Only its empty
        // to nonempty transition publishes a signal; no state-lane turn is needed.
        if (Interlocked.Or(ref _pendingReadyDomains, (int)readyDomains) != 0)
            return;
        _applicationSource?.Signal();
    }

    private MeshReadyDomains TakePendingReadyDomains() =>
        (MeshReadyDomains)Interlocked.Exchange(ref _pendingReadyDomains, 0);

    private ValueTask RunTurn(
        ZLinkProcessExecutionPool.ApplicationTurn worker,
        CancellationToken cancellationToken
    )
    {
        worker.Started = Environment.TickCount64;
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.CompletedTask;
        worker.Ready.MaximumRecords = ReadyOwnersPerBatch;
        var root = worker.Pending;
        var draining = DrainResidueAsync(
            worker.Ready,
            worker.Received,
            worker.Pending,
            cancellationToken
        );
        if (!draining.IsCompletedSuccessfully)
        {
            var completion = CompleteSuspendedTurnAsync(
                draining,
                worker.Ready,
                worker.Received,
                worker.Pending
            );
            worker.Transfer();
            _applicationSource!.Retain(completion, worker, root);
            return ValueTask.CompletedTask;
        }
        (worker.Ready, worker.Received, var pending) = draining.Result;
        for (var index = pending.Count - 1; index >= 0; index--)
        {
            if (!pending[index].IsCompleted)
                continue;
            ObserveDispatchResult(pending[index]);
            pending.RemoveAt(index);
        }
        if (pending.Count == 0)
        {
            pending.Routes = null;
            worker.Pending = pending;
            return ValueTask.CompletedTask;
        }
        _applicationSource!.Retain(new ValueTask(Task.WhenAll(pending)), worker, root);
        return ValueTask.CompletedTask;
    }

    private static async ValueTask CompleteSuspendedTurnAsync(
        ValueTask<(MeshReadyBatch, MeshReceiveBatch, MeshPending)> draining,
        MeshReadyBatch ready,
        MeshReceiveBatch received,
        MeshPending pending
    )
    {
        try
        {
            (ready, received, pending) = await draining.ConfigureAwait(false);
        }
        finally
        {
            ready.Dispose();
            received.Dispose();
            if (pending.Count != 0)
                await Task.WhenAll(pending).ConfigureAwait(false);
        }
    }

    private void ObserveDispatchResult(Task result)
    {
        try
        {
            result.GetAwaiter().GetResult();
        }
        catch (Exception exception)
        {
            if (_applicationTaskRunner is null)
                throw;
            _applicationTaskRunner.ErrorSink.ReportRuntimeTaskException(
                "mesh-application-worker",
                exception
            );
        }
    }

    private static void ObserveDispatchResult(ValueTask result, MeshPending pending)
    {
        if (result.IsCompletedSuccessfully)
            result.GetAwaiter().GetResult();
        else
            pending.Add(result.AsTask());
    }

    private static void ObserveDispatchResult(
        (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain) result,
        MeshPending pending
    )
    {
        // Submission has returned. The queue reserved this wake while committing
        // its first item; this worker now owns that same drain and its async result.
        if (result.Drain is { } drain)
            ObserveDispatchResult(drain(CancellationToken.None), pending);
        ObserveDispatchResult(result.Completion, pending);
    }

    private async ValueTask<(MeshReadyBatch, MeshReceiveBatch, MeshPending)> DrainResidueAsync(
        MeshReadyBatch readyBatch,
        MeshReceiveBatch receiveBatch,
        MeshPending pending,
        CancellationToken cancellationToken
    )
    {
        var domains = TakePendingReadyDomains();
        var startedAt = Stopwatch.GetTimestamp();
        while (domains != MeshReadyDomains.None)
        {
            readyBatch.Reset();
            bool residue;
            try
            {
                // Claims are nonblocking; source readiness reserves the next turn.
                // A claim never occupies a physical worker while waiting for ingress.
                residue = await _node
                    .DrainReadyAsync(domains, readyBatch, RecvFlags.DontWait)
                    .ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                return (readyBatch, receiveBatch, pending);
            }
            catch (ZlinkException)
            {
                return (readyBatch, receiveBatch, pending);
            }

            if (residue)
                SignalReady(domains);
            for (var i = 0; i < readyBatch.Count; i++)
            {
                var dispatch = DrainClaimAsync(
                    readyBatch,
                    i,
                    receiveBatch,
                    pending,
                    cancellationToken
                );
                if (dispatch.IsCompletedSuccessfully)
                    dispatch.GetAwaiter().GetResult();
                else
                {
                    // Preparation may read the Store. Transfer its batches and results
                    // together: its continuation must not mutate the worker's next
                    // batch/list. The retained claim preserves this owner's order.
                    var suspended = JoinClaimAsync(dispatch, readyBatch, receiveBatch, pending);
                    readyBatch = new MeshReadyBatch { MaximumRecords = ReadyOwnersPerBatch };
                    receiveBatch = new MeshReceiveBatch();
                    pending = pending.NextClaim = new MeshPending();
                    ObserveDispatchResult(suspended, pending);
                }
            }
            readyBatch.Reset();
            // One shared worker drain processes successive records and owners.
            // Selecting the same owner again does not reset its time budget.
            if (
                cancellationToken.IsCancellationRequested
                || Stopwatch.GetElapsedTime(startedAt)
                    >= ZLinkExecutionLanePolicy.Default.OwnerTimeBudget
            )
                break;
            domains = TakePendingReadyDomains();
        }
        return (readyBatch, receiveBatch, pending);
    }

    private static async ValueTask JoinClaimAsync(
        ValueTask dispatch,
        MeshReadyBatch readyBatch,
        MeshReceiveBatch receiveBatch,
        MeshPending pending
    )
    {
        try
        {
            await dispatch.ConfigureAwait(false);
        }
        finally
        {
            readyBatch.Dispose();
            receiveBatch.Dispose();
            if (pending.Count != 0)
                await Task.WhenAll(pending).ConfigureAwait(false);
        }
    }

    private async ValueTask DrainClaimAsync(
        MeshReadyBatch readyBatch,
        int index,
        MeshReceiveBatch receiveBatch,
        MeshPending pending,
        CancellationToken cancellationToken
    )
    {
        // The claim owner identifies the local consumer the records belong to.
        // Spot owners carry the hosting spot's rid directly; actor owners carry
        // only the actor identity (core leaves their spot_rid empty), so the
        // hosting spot is resolved through the node's actor table. Receive
        // records key per-spot dispatch by this owner rid: their own
        // SourceSpotId is the remote sender's spot (or empty for
        // session-relayed actor sends), so it cannot address the local consumer.
        var readyRecord = readyBatch[index];
        var ownerSpotId = readyRecord.SpotId;
        if (
            string.IsNullOrEmpty(ownerSpotId)
            && readyRecord.OwnerKind == MeshOwnerKind.Actor
            && readyRecord.Actor.ActorId is { Length: > 0 } ownerActorId
        )
            try
            {
                if (_node.ActorLookup(ownerActorId, out var ownerLocation))
                    ownerSpotId = ownerLocation.SpotId;
            }
            catch (ZlinkException) { }
        var claim = readyBatch.TakeClaim(index);

        List<ZLinkBackendRouteReceived>? nodeRoutes = null;
        SpotDispatchState? routeDispatch = null;
        try
        {
            // Release every claim after one bounded turn. Each application
            // record already carries the permit its source obtained before
            // posting it to the owner mailbox.
            receiveBatch.MaximumRecords = ZLinkReceiveBatchBudget.MaximumRecords;
            receiveBatch.MaximumBytes = ZLinkReceiveBatchBudget.MaximumBytes;
            receiveBatch.StartedAt = Stopwatch.GetTimestamp();
            if (!await claim.ReceiveAsync(receiveBatch, RecvFlags.DontWait).ConfigureAwait(false))
                return;

            try
            {
                for (var record = 0; record < receiveBatch.Count; record++)
                {
                    ZLinkServiceWireCodec.RequestSourceFence? requestSource;
                    try
                    {
                        if (receiveBatch[record].SpotTargetAdmission is { } target)
                        {
                            var delivery = await target.Confirm().ConfigureAwait(false);
                            if (delivery != DeliveryDecision.Accepted)
                            {
                                if (delivery == DeliveryDecision.Rejected)
                                    target.Reject?.Invoke(null);
                                receiveBatch.TakePayloadOwner(record)?.Dispose();
                                continue;
                            }
                        }
                        requestSource = await AcceptRecordSourceAsync(
                                receiveBatch,
                                record,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    }
                    catch (Exception error) when (!cancellationToken.IsCancellationRequested)
                    {
                        // Spec 04: authority failure belongs to this record;
                        // the rest of the claim still performs its own acceptance.
                        var current = receiveBatch[record];
                        if (current.SpotTargetAdmission?.Reject is { } reject)
                            reject(error);
                        else if (
                            current.Kind
                            is MeshRecordKind.SpotRequest
                                or MeshRecordKind.ActorRequest
                        )
                        {
                            var terminal = ZLinkRequestFailureMapper.TargetFailureReply(error);
                            current.ReplyTerminal(terminal.Result, (uint)terminal.FailureCode);
                        }
                        receiveBatch.TakePayloadOwner(record)?.Dispose();
                        if (current.SpotTargetAdmission?.Reject is null)
                            pending.Add(Task.FromException(error));
                        continue;
                    }
                    // The claim owns the batch through dispatch. Read the record in place
                    // so suspended turns keep only the batch and its index.
                    var deferred = DispatchRecord(
                        receiveBatch,
                        record,
                        receiveBatch[record],
                        requestSource,
                        ownerSpotId,
                        readyRecord.Actor,
                        ref nodeRoutes,
                        pending,
                        ref routeDispatch
                    );
                    if (!deferred.IsCompletedSuccessfully)
                        await deferred.ConfigureAwait(false);

                    // A malformed or unsupported record may not transfer its
                    // owner. Return both the payload owner and its permit in
                    // this same bounded turn.
                    if (receiveBatch.GetApplicationJobAdmission(record) is not null)
                        receiveBatch.TakePayloadOwner(record)?.Dispose();
                }
            }
            finally
            {
                if (routeDispatch is not null)
                    ObserveDispatchResult(
                        routeDispatch.Raise(ZLinkBackendSpotDispatchEvent.RouteReadable),
                        pending
                    );
            }
            // Start this owner's records in claim order. A suspended handler's
            // result remains with the worker, while the claim returns for the
            // next bounded batch and other owners run on their own workers.
            var previous = pending.Routes;
            if (nodeRoutes is not null)
                pending.Routes = nodeRoutes;
            var dispatch = DispatchNodeRoutes(nodeRoutes, cancellationToken);
            if (nodeRoutes is not null && dispatch.IsCompleted)
                pending.Routes = previous;
            // The asynchronous handler owns this list until its result completes.
            // Clearing it here invalidates an enumerator suspended inside the handler.
            nodeRoutes = null;
            ObserveDispatchResult(dispatch, pending);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (ObjectDisposedException) { }
        catch (Exception exception)
        {
            if (_applicationTaskRunner is null)
                throw;
            _applicationTaskRunner.ErrorSink.ReportRuntimeTaskException(
                "mesh-application-worker",
                exception
            );
        }
        finally
        {
            try
            {
                if (nodeRoutes is not null)
                    foreach (var received in nodeRoutes)
                        received.Dispose();
            }
            finally
            {
                receiveBatch.Reset();
            }
        }
    }

    internal ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptRecordSourceAsync(
        MeshReceiveBatch batch,
        int index,
        CancellationToken cancellationToken
    )
    {
        var record = batch[index];
        if (
            !AcceptsRequestSource(record.Kind)
            || ZLinkMeshRecordAdapters.IsDisconnectNotification(batch, index)
        )
            return default;
        if (TryAcceptBoundSessionSendSource(record, out var boundSource))
            return ValueTask.FromResult<ZLinkServiceWireCodec.RequestSourceFence?>(boundSource);
        return AcceptRequestSourceAsync(
            record.SourceNodeRid,
            record.SourceBindingGeneration,
            cancellationToken
        );
    }

    private bool TryAcceptBoundSessionSendSource(
        in MeshReceiveRecord record,
        out ZLinkServiceWireCodec.RequestSourceFence source
    )
    {
        source = default;
        if (
            record.Kind != MeshRecordKind.ActorSend
            || record.MessageFollowHopCount != 0
            || record.SourceNodeRid.IsEmpty
            || record.SourceBindingGeneration == 0
            || record.ActorPacket
                is not Pb.ActorSend { BoundSessionTail: { } tail, TargetActor: { } target }
            || string.IsNullOrEmpty(target.ActorId)
            || tail.SourceSessionRid.IsEmpty
            || Volatile.Read(ref _boundSessionLookup) is not { } lookup
            || lookup(target.ActorId) is not { } binding
        )
            return false;

        var expectedSessionNodeRid = binding.SessionNodeRid ?? _localNodeRid;
        if (
            expectedSessionNodeRid.IsEmpty
            || expectedSessionNodeRid != record.SourceNodeRid
            || binding.SessionOwnerNodeGeneration == 0
            || binding.SessionOwnerNodeGeneration != record.SourceBindingGeneration
            || binding.ObjectGeneration != target.ActorObjectGeneration
            || binding.BindingGeneration != tail.SourceBindingGeneration
            || binding.SessionRid != RoutingId.From(tail.SourceSessionRid.Span)
            || string.IsNullOrWhiteSpace(binding.SessionOwnerId)
            || binding.SessionOwnerLeaseGeneration == 0
        )
            return false;

        source = new ZLinkServiceWireCodec.RequestSourceFence(
            binding.SessionOwnerId,
            binding.SessionOwnerLeaseGeneration,
            expectedSessionNodeRid,
            binding.SessionOwnerNodeGeneration
        );
        return true;
    }

    private static bool AcceptsRequestSource(MeshRecordKind kind) =>
        kind
            is MeshRecordKind.SpotSend
                or MeshRecordKind.SpotRequest
                or MeshRecordKind.ActorSend
                or MeshRecordKind.ActorRequest;

    private ValueTask DispatchRecord(
        MeshReceiveBatch batch,
        int index,
        in MeshReceiveRecord record,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource,
        string ownerSpotId,
        ActorRef ownerActor,
        ref List<ZLinkBackendRouteReceived>? nodeRoutes,
        MeshPending pending,
        ref SpotDispatchState? routeDispatch
    )
    {
        switch (record.Kind)
        {
            case MeshRecordKind.Completion:
                ResolveCompletion(batch, index, record);
                return default;
            case MeshRecordKind.NodeSend:
            case MeshRecordKind.NodeRequest:
            case MeshRecordKind.ChannelSend:
            case MeshRecordKind.ChannelRequest:
                EnqueueNodeRoute(batch, index, record, ref nodeRoutes, pending);
                return default;
            case MeshRecordKind.SpotSend:
            case MeshRecordKind.SpotRequest:
            case MeshRecordKind.SpotMulticast:
            case MeshRecordKind.SpotControl:
            case MeshRecordKind.ActorSend:
            case MeshRecordKind.ActorRequest:
                var spotId = string.IsNullOrEmpty(ownerSpotId) ? record.SourceSpotId : ownerSpotId;
                var key = ZLinkSpotId.FromBoundary(spotId, nameof(ownerSpotId));
                if (record.Kind is MeshRecordKind.SpotSend or MeshRecordKind.SpotRequest)
                {
                    routeDispatch =
                        DispatchSpotRoute(key, batch, index, record, requestSource, pending)
                        ?? routeDispatch;
                    return default;
                }
                return DispatchSpotRecordAsync(
                    key,
                    batch,
                    index,
                    requestSource,
                    ownerActor,
                    pending
                );
            default:
                return default;
        }
    }

    private SpotDispatchState? DispatchSpotRoute(
        ZLinkSpotId key,
        MeshReceiveBatch batch,
        int index,
        in MeshReceiveRecord record,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource,
        MeshPending pending
    )
    {
        if (
            _spots.TryGetValue(key, out var state)
            && TryEnqueueRoute(state, key, batch, index, record, requestSource)
        )
        {
            record.SpotTargetAdmission?.Admission?.Complete();
            return state;
        }

        try
        {
            if (record.Kind == MeshRecordKind.SpotRequest)
            {
                var failure = UnavailableSpot();
                ZLinkSpotReplySubmitter.EnsureSubmitted(
                    record.ReplyTerminal(failure.Result, (uint)failure.FailureCode)
                );
            }
            else
                record.TargetSpot?.ReportDiscardedSend(record.SourceNodeRid);
        }
        catch (Exception error)
        {
            pending.Add(Task.FromException(error));
        }
        finally
        {
            if (state is null)
                batch.TakePayloadOwner(index)?.Dispose();
        }
        return null;
    }

    private async ValueTask DispatchSpotRecordAsync(
        ZLinkSpotId key,
        MeshReceiveBatch batch,
        int index,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource,
        ActorRef ownerActor,
        MeshPending pending
    )
    {
        if (!_spots.TryGetValue(key, out var state))
            state = await _lane
                .RunAsync(
                    static work => work.Pump.RegisterSpotOnLane(work.Key, target: null, out _),
                    (Pump: this, Key: key)
                )
                .ConfigureAwait(false);
        var record = batch[index];
        switch (record.Kind)
        {
            case MeshRecordKind.SpotMulticast:
                EnqueueSubscribe(batch, index, record, state, pending);
                break;
            case MeshRecordKind.SpotControl:
                EnqueueSpotControl(batch, index, record, state, pending);
                break;
            case MeshRecordKind.ActorSend:
            case MeshRecordKind.ActorRequest:
                EnqueueActor(batch, index, record, requestSource, state, ownerActor, pending);
                break;
        }
    }

    private void ResolveCompletion(MeshReceiveBatch batch, int index, MeshReceiveRecord record)
    {
        var parts = record.PartCount > 0 ? batch.RetainMessage(index) : Array.Empty<Message>();
        _completions.Complete(record, parts);
    }

    internal static bool TryEnqueueRoute(
        SpotDispatchState state,
        ZLinkSpotId key,
        MeshReceiveBatch batch,
        int index,
        in MeshReceiveRecord record,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource
    )
    {
        var reply = record.Kind
            is MeshRecordKind.NodeRequest
                or MeshRecordKind.ChannelRequest
                or MeshRecordKind.SpotRequest
            ? record.CaptureReplyRoute()
            : null;
        var deadlineUnixMs = ZLinkMeshRecordAdapters.NormalizeDeadline(record.DeadlineUnixMs);
        // The route takes both the message parts and their admission. The batch
        // releases only parts that dispatch did not transfer.
        var parts = batch.TakeMessage(index);
        var payloadOwner = batch.TakePayloadOwner(index);
        var enqueued = false;
        try
        {
            var route = new ZLinkBackendRouteReceived(
                parts,
                record.SourceNodeRid,
                record.SourceSpotId,
                record.ReplyRouteId != 0 ? record.ReplyRouteId
                    : record.OperationId == default ? null
                    : record.OperationId.Low,
                reply,
                wireMetadata: record.ApplicationMetadata,
                operationId: record.OperationId,
                targetNodeGeneration: record.TargetNodeGeneration,
                authorityOwnerGeneration: record.AuthorityOwnerGeneration,
                ownerLeaseGeneration: record.OwnerLeaseGeneration,
                messageFollowHopCount: record.MessageFollowHopCount,
                sourceNodeGeneration: record.SourceBindingGeneration,
                requestSource: requestSource,
                deadlineUnixMs: deadlineUnixMs,
                payloadOwner: payloadOwner,
                instanceIntent: record.InstanceIntent,
                readyInstanceRoute: record.ReadyInstanceRoute,
                terminalReply: record.CaptureTerminalReplyRoute()
            );
            lock (state)
            {
                // Removal clears the id and rekey moves it under this same lock.
                if (
                    state.RegisteredId == key
                    && (
                        record.TargetSpot is not { } expected
                        || (expected.IsActive && ReferenceEquals(state.Target, expected))
                    )
                )
                {
                    state.Routes.Enqueue(route);
                    enqueued = true;
                    return true;
                }
            }
        }
        finally
        {
            if (!enqueued)
            {
                try
                {
                    ZLinkMessageParts.DisposeAll(parts);
                }
                finally
                {
                    payloadOwner?.Dispose();
                }
            }
        }
        return false;
    }

    // Node/channel-addressed records (owned by the node). Requests carry the reply
    // token exactly like the per-spot route plane; channel records also carry the
    // addressed channel name so the node dispatcher can select the channel
    // membership's handler set. Delivered to the node-level route consumer; if none
    // is registered (no MeshNode route/channel handlers), the retained parts are
    // released so a dropped record cannot leak.
    private void EnqueueNodeRoute(
        MeshReceiveBatch batch,
        int index,
        MeshReceiveRecord record,
        ref List<ZLinkBackendRouteReceived>? nodeRoutes,
        MeshPending pending
    )
    {
        var nativeReply = record.NativeApplicationReply;
        var reply =
            nativeReply is null
            && record.Kind is MeshRecordKind.NodeRequest or MeshRecordKind.ChannelRequest
                ? record.CaptureReplyRoute()
                : null;
        var parts = record.ApplicationPayloadView is null
            ? RetainParts(batch, index)
            : Array.Empty<Message>();
        var payloadOwner = batch.TakePayloadOwner(index);
        var received = new ZLinkBackendRouteReceived(
            parts,
            record.SourceNodeRid,
            record.SourceSpotId,
            record.OperationId == default ? null : record.OperationId.Low,
            reply,
            record.Kind is MeshRecordKind.ChannelSend or MeshRecordKind.ChannelRequest
                ? record.ChannelName
                : null,
            operationId: record.OperationId,
            targetNodeGeneration: record.TargetNodeGeneration,
            authorityOwnerGeneration: record.AuthorityOwnerGeneration,
            ownerLeaseGeneration: record.OwnerLeaseGeneration,
            messageFollowHopCount: record.MessageFollowHopCount,
            sourceNodeGeneration: record.SourceBindingGeneration,
            wireMetadata: record.ApplicationMetadata,
            payloadOwner: payloadOwner,
            applicationPayloadView: record.ApplicationPayloadView,
            nativeApplicationReply: nativeReply
        );
        if (_nodeRouteHandler is null)
        {
            received.Dispose();
            return;
        }

        // Only overlapping batches need a link to a still-running dispatch.
        nodeRoutes ??= pending.Routes is { } previous
            ? new RouteBatch(batch.Count) { Previous = previous }
            : new List<ZLinkBackendRouteReceived>(batch.Count);
        nodeRoutes.Add(received);
    }

    internal ValueTask DispatchNodeRoutes(
        IReadOnlyList<ZLinkBackendRouteReceived>? nodeRoutes,
        CancellationToken cancellationToken
    )
    {
        if (nodeRoutes is null)
            return ValueTask.CompletedTask;
        var handler = _nodeRouteHandler;
        if (handler is not null)
        {
            return handler(nodeRoutes, cancellationToken);
        }

        foreach (var received in nodeRoutes)
            received.Dispose();
        return ValueTask.CompletedTask;
    }

    private void EnqueueSubscribe(
        MeshReceiveBatch batch,
        int index,
        MeshReceiveRecord record,
        SpotDispatchState state,
        MeshPending pending
    )
    {
        var metadata = ZLinkMeshMetadataCodec.ProjectWireMetadata(record.ApplicationMetadata);

        var parts = RetainParts(batch, index);
        var message = new ZLinkBackendSubscribeMessage(
            record.ChannelName ?? string.Empty,
            record.Topic ?? string.Empty,
            parts,
            metadata,
            batch.TakePayloadOwner(index)
        );
        state.Subscriptions.Enqueue(message);
        ObserveDispatchResult(
            state.Raise(ZLinkBackendSpotDispatchEvent.SubscribeReadable),
            pending
        );
    }

    private void EnqueueSpotControl(
        MeshReceiveBatch batch,
        int index,
        MeshReceiveRecord record,
        SpotDispatchState state,
        MeshPending pending
    )
    {
        if (record.OperationKind == MeshOperationKind.ActorJoin)
        {
            // Actor-join admission record: build a framework join request.
            var join = ZLinkMeshRecordAdapters.ToActorJoinRequest(batch, index, record);
            if (batch.TakePayloadOwner(index) is { } payloadOwner)
                join.AttachPayloadOwner(payloadOwner);
            state.ActorJoins.Enqueue(join);
            ObserveDispatchResult(
                state.Raise(ZLinkBackendSpotDispatchEvent.ActorJoinReadable),
                pending
            );
            return;
        }

        if (record.ActorControl is { } control)
        {
            var lifecycle = ZLinkMeshRecordAdapters.ToLifecycleEvent(control);
            if (lifecycle is { } value)
            {
                state.Lifecycles.Enqueue(value);
                ObserveDispatchResult(
                    state.Raise(ZLinkBackendSpotDispatchEvent.ActorLifecycleReadable),
                    pending
                );
            }
        }
    }

    private void EnqueueActor(
        MeshReceiveBatch batch,
        int index,
        MeshReceiveRecord record,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource,
        SpotDispatchState state,
        ActorRef ownerActor,
        MeshPending pending
    )
    {
        var requestId = record.Kind == MeshRecordKind.ActorRequest ? record.ReplyRouteId : 0;
        var directReply = requestId == 0 ? null : record.CaptureReplyRoute();
        var parts = ZLinkMeshRecordAdapters.ToActorParts(
            batch,
            index,
            record,
            ownerActor,
            requestId,
            requestSource,
            directReply
        );
        if (parts.Count == 0)
            return;
        // The record's permit carries its origin. Without a Framework queue the
        // record has no permit, and binding ingress is remote.
        var origin =
            batch.GetApplicationJobAdmission(index)?.Origin ?? ZLinkApplicationJobOrigin.Remote;
        ObserveDispatchResult(
            state.RaiseActor(origin, parts, batch.TakePayloadOwner(index)),
            pending
        );
    }

    private static IReadOnlyList<Message> RetainParts(MeshReceiveBatch batch, int index)
    {
        return batch.RetainMessage(index);
    }

    public ValueTask DisposeAsync() => StopAsync(CancellationToken.None);

    internal async ValueTask StopAsync(CancellationToken deadline)
    {
        var stopped = await _lane.RunAsync(StopOnLane).ConfigureAwait(false);
        if (stopped is null)
            return;
        _node.CloseSubmissions();
        var (stop, applicationSource) = stopped.Value;
        stop?.Cancel();

        if (applicationSource is null)
            await CompleteAsync(Task.CompletedTask).ConfigureAwait(false);
        else
            await ZLinkApplicationSourceStop
                .StopAsync(applicationSource, deadline, FailCompletionsAsync, CompleteAsync)
                .ConfigureAwait(false);
        return;

        async Task CompleteAsync(Task disposal)
        {
            var failures = new ZLinkFailureCollector();
            await failures.CaptureAsync(() => new ValueTask(disposal)).ConfigureAwait(false);
            await failures.CaptureAsync(FailCompletionsAsync).ConfigureAwait(false);
            failures.Capture(() => stop?.Dispose());
            failures.ThrowIfAny();
        }
    }

    private async ValueTask FailCompletionsAsync()
    {
        _completions.FailAll(RequestResult.Terminated);
        await _completions.CompletionDrained.ConfigureAwait(false);
    }

    private void ReportWorkerFailure(Exception error) =>
        ObserveDispatchResult(Task.FromException(error));

    private (
        CancellationTokenSource? Stop,
        ZLinkProcessExecutionPool.ApplicationSource? ApplicationSource
    )? StopOnLane()
    {
        if (_disposed)
            return null;
        _disposed = true;
        return (_stop, _applicationSource);
    }

    // Per-spot decoded-record queues plus the registered dispatch-event handler.
    internal sealed class SpotDispatchState(ZLinkManagedSpot? target, ZLinkSpotId spotId = default)
    {
        internal ZLinkSpotId RegisteredId { get; set; } = spotId;

        public ZLinkManagedSpot? Target { get; set; } = target;

        public Func<
            ZLinkBackendSpotDispatchInfo,
            (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain)
        >? DispatchHandler { get; set; }

        public ConcurrentQueue<ZLinkBackendRouteReceived> Routes { get; } = new();

        public ConcurrentQueue<ZLinkBackendSubscribeMessage> Subscriptions { get; } = new();

        public ConcurrentQueue<ZLinkBackendActorJoinRequest> ActorJoins { get; } = new();

        public ConcurrentQueue<ZLinkBackendSpotActorLifecycleEvent> Lifecycles { get; } = new();

        public (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain) Raise(
            ZLinkBackendSpotDispatchEvent kind
        )
        {
            return DispatchHandler?.Invoke(new ZLinkBackendSpotDispatchInfo(null, kind))
                ?? (ValueTask.CompletedTask, null);
        }

        public (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain) RaiseActor(
            ZLinkApplicationJobOrigin origin,
            IReadOnlyList<ZLinkBackendActorPart> parts,
            IDisposable? payloadOwner
        )
        {
            var handler = DispatchHandler;
            if (handler is null)
            {
                foreach (var part in parts)
                    part.Message.Dispose();
                payloadOwner?.Dispose();
                return (ValueTask.CompletedTask, null);
            }
            try
            {
                return handler(
                    new ZLinkBackendSpotDispatchInfo(
                        origin,
                        ZLinkBackendSpotDispatchEvent.ActorReadable,
                        ActorParts: parts,
                        ActorPayloadOwner: payloadOwner
                    )
                );
            }
            catch
            {
                foreach (var part in parts)
                    part.Message.Dispose();
                payloadOwner?.Dispose();
                throw;
            }
        }
    }
}
