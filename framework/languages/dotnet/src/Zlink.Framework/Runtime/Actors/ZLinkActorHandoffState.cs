using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Actors;

internal sealed class ZLinkActorHandoffState(
    string actorId,
    TimeProvider timeProvider,
    Action<string>? diagnostic = null,
    ZLinkBoundedIngressAdmission? sourceIngressAdmission = null,
    ZLinkBoundedIngressAdmission? sourceHoldAdmission = null
)
{
    internal readonly ZLinkStateLane _lane = new();
    internal readonly List<ZLinkActorHandoffFrame> _frames = [];
    internal readonly List<ZLinkActorHandoffFrame> _sourceHoldFrames = [];

    // A null value claims the arrival index while ReserveCanonicalMaintenanceTrailing
    // invokes the caller-owned reservation callback outside the state lane.
    private readonly Dictionary<long, Task?> _canonicalMaintenanceReplayReservations = [];
    private readonly ZLinkBoundedIngressAdmission _sourceIngressAdmission =
        sourceIngressAdmission ?? new ZLinkBoundedIngressAdmission();
    private readonly ZLinkBoundedIngressAdmission _sourceHoldAdmission =
        sourceHoldAdmission ?? new ZLinkBoundedIngressAdmission();
    private CancellationTokenSource? _messageFollowExpiry;
    private ZLinkActorMessageFollowRoute? _messageFollowRoute;
    private ZLinkBackendActorRef? _staleSourceActor;
    private string? _handoffId;
    private ZLinkRemoteActorJoinRequest? _joinRequest;
    private volatile ZLinkActorSourceHandoffPhase _sourcePhase;
    private volatile ZLinkActorTargetHandoffPhase _targetPhase;
    private TaskCompletionSource? _targetCompletion;
    private TaskCompletionSource? _targetReplayCompletion;
    private long _arrivalIndex;
    private int _importedFrameCount;
    private int _sourceCommittedFrameCount = -1;
    private int _sourceCommittedHoldCount;
    private bool _sourceTrailingImported;
    private bool _sourceCaptureSealed;
    private volatile bool _deferredJoinCapture;
    private bool _deferredJoinAwaitingTarget;
    private TaskCompletionSource<ZLinkRemoteActorJoinReply>? _preparation;
    private bool _joinedNotificationInFlight;
    private bool _joinedNotificationCompleted;
    private bool _sourceMembershipLeaveSubmitted;
    private TaskCompletionSource? _sourceCompletion;
    private Action? _releaseSourceMembershipNotice;
    private DurablePrefix? _canonicalMaintenanceDrain;

    private sealed record DurablePrefix(
        Task Terminal,
        Func<ZLinkActorHandoffFrame, Task>? Admit = null
    );

    // Only the handoff lane writes capture. Begin capture runs in the current
    // Actor turn (or target completion), before any subsequent application
    // claim. EndDeferredJoinCapture publishes false in that lane before its
    // caller notifies the mailbox. The record then claims its frame through
    // the same lane before invoking its handler. This acquire read is a
    // projection of that lane-owned fact, not a second execution permission.
    internal bool DurablePrefixCanRun => !_deferredJoinCapture;

    internal Task AdmitDurablePrefix(
        string handoffId,
        Func<ZLinkActorHandoffFrame, Task> admit,
        long? acceptedThrough = null
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    throw new InvalidOperationException(
                        "Actor durable prefix has no active target."
                    );
                if (_canonicalMaintenanceDrain is { } previous)
                    return previous.Terminal;
                if (_targetPhase != ZLinkActorTargetHandoffPhase.Replaying)
                    throw new InvalidOperationException(
                        "Actor durable prefix has no replay phase."
                    );
                var terminals = new List<Task>(_frames.Count);
                var ordered = acceptedThrough is { } through
                    ? _frames
                        .OrderBy(frame => RelocationQueueGroup(frame, through))
                        .ThenBy(static frame => frame.ArrivalIndex)
                    : (IEnumerable<ZLinkActorHandoffFrame>)_frames;
                foreach (var frame in ordered)
                {
                    terminals.Add(admit(frame));
                }
                var terminal = Task.WhenAll(terminals);
                ObserveTerminal(terminal);
                _canonicalMaintenanceDrain = new DurablePrefix(terminal, admit);
                // Queue ownership is established, but public Join completion
                // still owns admission. Complete releases the reserved prefix.
                return terminal;
            })
        );
    }

    private static int RelocationQueueGroup(ZLinkActorHandoffFrame frame, long acceptedThrough)
    {
        if (frame.ArrivalIndex <= acceptedThrough)
            return 0;
        return frame.RouteContext.MessageFollowHopCount != 0 ? 1 : 2;
    }

    internal Task TargetActivation =>
        AwaitStateLane(
            _lane.RunAsync(() =>
                _targetCompletion?.Task
                ?? throw new InvalidOperationException("Actor target activation is missing.")
            )
        );

    internal void ClaimDurableFrame(ZLinkActorHandoffFrame frame) =>
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!_frames.Remove(frame))
                    throw new InvalidOperationException(
                        "Actor durable frame changed its payload owner before claim."
                    );
                frame.Withdraw = null;
            })
        );

    internal async ValueTask WithdrawDeferredSuffixAsync()
    {
        var suffix = AwaitStateLane(
            _lane.RunAsync(() =>
                _frames.Where(static frame => frame.Withdraw is not null).ToArray()
            )
        );
        foreach (var frame in suffix)
        {
            if (!await frame.Withdraw!().ConfigureAwait(false))
                throw new InvalidOperationException(
                    "An unstarted Actor suffix was claimed across its lifecycle barrier."
                );
            AwaitStateLane(_lane.RunAsync(() => frame.Withdraw = null));
        }
    }

    private IDisposable? _pendingShutdownToken;

    /// <summary>
    /// The SafeToShutdown obligation token for the relocation unit currently
    /// sealed on this Actor (spec 30 §11). The owning source runtime sets
    /// this atomically with <see cref="SealCapture(IDisposable, Action)"/>; this class releases it
    /// exactly once, in <see cref="ClearMessageFollowRouteLocked"/>, which
    /// every source exit path — commit-then-S4, abort and reset — already
    /// funnels through. A fresh <see cref="BeginCapture"/> can start before
    /// a previous Message Follow route's window fully elapses (its
    /// background removal then no-ops on the stale route it holds); the
    /// setter disposes whatever token it replaces so that orphaned case
    /// still releases its obligation instead of leaking it forever.
    /// </summary>
    internal IDisposable? PendingShutdownToken
    {
        get => AwaitStateLane(_lane.RunAsync(() => _pendingShutdownToken));
        set => AwaitStateLane(_lane.RunAsync(() => SetPendingShutdownToken(value)));
    }

    private void SetPendingShutdownToken(IDisposable? value)
    {
        var previous = _pendingShutdownToken;
        _pendingShutdownToken = value;
        if (!ReferenceEquals(previous, value))
            previous?.Dispose();
    }

    public void BeginCapture()
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _sourcePhase
                        is ZLinkActorSourceHandoffPhase.Capturing
                            or ZLinkActorSourceHandoffPhase.AbortRestoring
                            or ZLinkActorSourceHandoffPhase.MessageFollowCommitted
                    || IsTargetHandoffActiveLocked()
                    || _targetPhase
                        is ZLinkActorTargetHandoffPhase.Failed
                            or ZLinkActorTargetHandoffPhase.Quarantined
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' already has an active handoff transaction."
                    );

                if (_deferredJoinCapture)
                {
                    _deferredJoinCapture = false;
                    var preserveCompletedTarget =
                        _targetPhase == ZLinkActorTargetHandoffPhase.Completed
                        || _canonicalMaintenanceDrain?.Admit is not null;
                    if (!preserveCompletedTarget)
                    {
                        _handoffId = null;
                        _joinRequest = null;
                        _preparation = null;
                        ResetJoinedNotificationFlagsLocked();
                        _targetCompletion = null;
                        _targetReplayCompletion = null;
                        _canonicalMaintenanceDrain = null;
                        _canonicalMaintenanceReplayReservations.Clear();
                        _targetPhase = ZLinkActorTargetHandoffPhase.Idle;
                    }
                    _sourceTrailingImported = false;
                    _sourceCaptureSealed = false;
                    _sourceCommittedFrameCount = -1;
                    _sourceCommittedHoldCount = 0;

                    _sourcePhase = ZLinkActorSourceHandoffPhase.Capturing;
                    _sourceCompletion = new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                    _sourceHoldAdmission.ReleaseAll();
                    ClearFramesLocked(_sourceHoldFrames);
                    return;
                }

                var retainsDurableSuffix =
                    _targetPhase == ZLinkActorTargetHandoffPhase.Completed
                    || _canonicalMaintenanceDrain?.Admit is not null;
                _handoffId = null;
                _joinRequest = null;
                _preparation = null;
                ResetJoinedNotificationFlagsLocked();
                _targetReplayCompletion = null;
                _canonicalMaintenanceDrain = null;
                _canonicalMaintenanceReplayReservations.Clear();
                _targetPhase = ZLinkActorTargetHandoffPhase.Idle;
                _sourceTrailingImported = false;
                _sourceCaptureSealed = false;
                _sourceCommittedFrameCount = -1;
                _sourceCommittedHoldCount = 0;

                _sourcePhase = ZLinkActorSourceHandoffPhase.Capturing;
                _sourceCompletion = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _sourceIngressAdmission.ReleaseAll();
                _sourceHoldAdmission.ReleaseAll();
                if (retainsDurableSuffix)
                    foreach (var frame in _frames)
                        frame.CanonicalEncodedLength = 0;
                else
                    ClearFramesLocked(_frames);
                ClearFramesLocked(_sourceHoldFrames);
                _arrivalIndex = _frames
                    .Select(static frame => frame.ArrivalIndex + 1)
                    .DefaultIfEmpty(0)
                    .Max();
            })
        );
    }

    public Task? BeginDeferredJoinCapture()
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _deferredJoinCapture
                    || _deferredJoinAwaitingTarget
                    || _sourcePhase != ZLinkActorSourceHandoffPhase.Idle
                    || _targetPhase
                        is ZLinkActorTargetHandoffPhase.Failed
                            or ZLinkActorTargetHandoffPhase.Quarantined
                )
                {
                    diagnostic?.Invoke(
                        $"deferred_join_capture_refused actor={actorId} "
                            + $"source_phase={_sourcePhase} target_phase={_targetPhase} "
                            + $"handoff={Zlink.Framework.Runtime.Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(_handoffId)} "
                            + $"deferred={_deferredJoinCapture}"
                    );
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' already has an active handoff transaction."
                    );
                }

                if (IsTargetHandoffActiveLocked())
                {
                    _deferredJoinAwaitingTarget = true;
                    diagnostic?.Invoke(
                        $"deferred_join_waiting_for_target actor={actorId} "
                            + $"target_phase={_targetPhase} handoff={Zlink.Framework.Runtime.Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(_handoffId)}"
                    );
                    return _targetCompletion?.Task
                        ?? throw new InvalidOperationException(
                            $"Actor '{actorId}' target handoff has no completion boundary."
                        );
                }

                BeginDeferredJoinCaptureLocked();
                return null;
            })
        );
    }

    private void BeginDeferredJoinCaptureLocked()
    {
        _sourceIngressAdmission.ReleaseAll();
        _sourceHoldAdmission.ReleaseAll();
        if (
            _targetPhase != ZLinkActorTargetHandoffPhase.Completed
            && _canonicalMaintenanceDrain?.Admit is null
        )
            ClearFramesLocked(_frames);
        else
            for (var index = 0; index < _frames.Count; index++)
                _frames[index].CanonicalEncodedLength = 0;
        ClearFramesLocked(_sourceHoldFrames);
        _arrivalIndex = _frames
            .Select(static frame => frame.ArrivalIndex + 1)
            .DefaultIfEmpty(0)
            .Max();
        _deferredJoinCapture = true;
    }

    private bool IsTargetHandoffActiveLocked() =>
        IsTargetAdmissionClosedLocked()
        || _targetPhase == ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
        || _targetPhase == ZLinkActorTargetHandoffPhase.Completed
            && _targetCompletion is { Task.IsCompleted: false };

    private bool IsTargetAdmissionClosedLocked() =>
        _targetPhase
            is ZLinkActorTargetHandoffPhase.Importing
                or ZLinkActorTargetHandoffPhase.AuthorityCommitted
                or ZLinkActorTargetHandoffPhase.NotifyingJoined
                or ZLinkActorTargetHandoffPhase.Prepared
                or ZLinkActorTargetHandoffPhase.Replaying;

    public void EndDeferredJoinCapture(Func<ZLinkActorHandoffFrame, Task, Task> admit)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_deferredJoinAwaitingTarget)
                {
                    _deferredJoinAwaitingTarget = false;
                    return;
                }
                if (!_deferredJoinCapture || _sourcePhase != ZLinkActorSourceHandoffPhase.Idle)
                    return;

                AdmitRestoredSourceFramesCore(
                    _frames.OrderBy(static frame => frame.ArrivalIndex).ToArray(),
                    admit
                );
                _deferredJoinCapture = false;
                _sourceIngressAdmission.ReleaseAll();
                _sourceHoldAdmission.ReleaseAll();
                ClearFramesLocked(_sourceHoldFrames);
                if (_canonicalMaintenanceDrain?.Admit is null)
                    _arrivalIndex = 0;
            })
        );
    }

    public bool IsSourceMigrationInProgress
    {
        get
        {
            return AwaitStateLane(
                _lane.RunAsync(() =>
                    _sourcePhase
                        is ZLinkActorSourceHandoffPhase.Capturing
                            or ZLinkActorSourceHandoffPhase.AbortRestoring
                            or ZLinkActorSourceHandoffPhase.MessageFollowCommitted
                )
            );
        }
    }

    internal bool CapturesSourceIngress
    {
        get
        {
            return AwaitStateLane(
                _lane.RunAsync(() =>
                    _deferredJoinCapture || _sourcePhase == ZLinkActorSourceHandoffPhase.Capturing
                )
            );
        }
    }

    internal bool IsSourceMigrationCommitted =>
        AwaitStateLane(_lane.RunAsync(() => _sourcePhase == ZLinkActorSourceHandoffPhase.Migrated));

    internal bool IsSourceRetired => AwaitStateLane(_lane.RunAsync(IsSourceRetiredOnStateLane));

    private bool IsSourceRetiredOnStateLane() =>
        _sourcePhase
            is ZLinkActorSourceHandoffPhase.Migrated
                or ZLinkActorSourceHandoffPhase.Expired;

    public bool RetainsSourceTombstone
    {
        get { return AwaitStateLane(_lane.RunAsync(() => _staleSourceActor is not null)); }
    }

    private static bool IsNonBlockingSourcePhase(ZLinkActorSourceHandoffPhase phase) =>
        phase
            is ZLinkActorSourceHandoffPhase.Idle
                or ZLinkActorSourceHandoffPhase.Migrated
                or ZLinkActorSourceHandoffPhase.Expired;

    private static bool IsNonBlockingTargetPhase(ZLinkActorTargetHandoffPhase phase) =>
        phase
            is ZLinkActorTargetHandoffPhase.Idle
                or ZLinkActorTargetHandoffPhase.Completed
                or ZLinkActorTargetHandoffPhase.RolledBack;

    private static void ClearFramesLocked(List<ZLinkActorHandoffFrame> frames)
    {
        for (var index = 0; index < frames.Count; index++)
            frames[index].AcceptedSessionCompletion?.CompleteIfInHandoff();
        frames.Clear();
    }

    // Lock-free hint for same-host Session dispatch: stays false in steady
    // state (zero state-lane hop, zero allocation) and turns true whenever a
    // source or target handoff phase may block or capture local ingress.
    internal bool MayBlockLocalDispatch =>
        _deferredJoinCapture
        || !IsNonBlockingSourcePhase(_sourcePhase)
        || !IsNonBlockingTargetPhase(_targetPhase);

    public bool BlocksLocalDispatch
    {
        get { return AwaitStateLane(_lane.RunAsync(BlocksLocalDispatchOnStateLane)); }
    }

    private bool BlocksLocalDispatchOnStateLane() =>
        !IsNonBlockingSourcePhase(_sourcePhase)
        || (
            !IsNonBlockingTargetPhase(_targetPhase)
            && _targetPhase != ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
        );

    public void CompleteSourceMigration()
    {
        TaskCompletionSource? completion;
        completion = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_sourcePhase != ZLinkActorSourceHandoffPhase.MessageFollowCommitted)
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' does not have a source migration to complete."
                    );
                _sourcePhase = ZLinkActorSourceHandoffPhase.Migrated;
                _releaseSourceMembershipNotice = null;
                completion = _sourceCompletion;
                _sourceCompletion = null;
                return completion;
            })
        );
        completion?.TrySetResult();
    }

    /// <summary>
    /// Clears the terminal state of the previous local source before this
    /// state is reused for a transferred target activation. The target
    /// import, including its replay queue, is already owned by this state and
    /// must remain intact.
    /// </summary>
    internal void PrepareForTransferredActivation()
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_deferredJoinCapture)
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' still has a deferred source capture."
                    );
                if (
                    _sourcePhase != ZLinkActorSourceHandoffPhase.Idle
                    && !IsSourceRetiredOnStateLane()
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' cannot prepare target activation while "
                            + $"source handoff is {_sourcePhase}."
                    );

                _sourcePhase = ZLinkActorSourceHandoffPhase.Idle;
                _sourceIngressAdmission.ReleaseAll();
                _sourceHoldAdmission.ReleaseAll();
                ClearFramesLocked(_sourceHoldFrames);
                _sourceCaptureSealed = false;
                _sourceCommittedFrameCount = -1;
                _sourceCommittedHoldCount = 0;

                _sourceCompletion?.TrySetResult();
                _sourceCompletion = null;
                _staleSourceActor = null;
                ClearMessageFollowRouteLocked();
                diagnostic?.Invoke("source_handoff_state_cleared_for_target_activation");
            })
        );
    }

    public Task WaitForSourceCompletionAsync(CancellationToken cancellationToken)
    {
        Task completion;
        completion = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _sourcePhase
                    is not (
                        ZLinkActorSourceHandoffPhase.Capturing
                        or ZLinkActorSourceHandoffPhase.MessageFollowCommitted
                    )
                )
                    return Task.CompletedTask;
                completion = (
                    _sourceCompletion ??= new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    )
                ).Task;
                return completion;
            })
        );
        return completion.WaitAsync(cancellationToken);
    }

    private void ReleaseSourceMembershipNotice()
    {
        _releaseSourceMembershipNotice?.Invoke();
        _releaseSourceMembershipNotice = null;
    }

    public ZLinkActorHandoffCaptureResult TryCapture(ZLinkSpotActorFrame frame) =>
        TryCapture<object?>(frame, null, null);

    // Generic state overload so per-frame call sites can use a cached static
    // lambda instead of allocating a closure over (runtime, frame) per frame.
    public ZLinkActorHandoffCaptureResult TryCapture<TState>(
        ZLinkSpotActorFrame frame,
        TState prepareState,
        Action<TState, ZLinkSpotActorFrame>? prepareCapture
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() => TryCaptureOnStateLane(frame, prepareState, prepareCapture))
        );
    }

    internal ZLinkActorHandoffCaptureResult TryCaptureTargetIngress(
        string handoffId,
        ZLinkSpotActorFrame frame,
        ZLinkFrameworkRuntime runtime,
        string receiverMeshName,
        out TaskCompletionSource<bool>? authorization
    )
    {
        TaskCompletionSource<bool>? pendingAuthorization = null;
        var result = AwaitStateLane(
            _lane.RunAsync(() =>
                _handoffId == handoffId && IsTargetAdmissionClosedLocked()
                    ? TryCaptureOnStateLane(
                        frame,
                        runtime,
                        (rt, fr) =>
                        {
                            ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(
                                rt,
                                receiverMeshName,
                                fr
                            );
                            pendingAuthorization = new TaskCompletionSource<bool>(
                                TaskCreationOptions.RunContinuationsAsynchronously
                            );
                            fr.TargetAdmission = pendingAuthorization.Task;
                        }
                    )
                    : ZLinkActorHandoffCaptureResult.NotSealed
            )
        );
        if (result == ZLinkActorHandoffCaptureResult.Captured)
            authorization = pendingAuthorization;
        else
        {
            frame.TargetAdmission = null;
            authorization = null;
        }
        return result;
    }

    private ZLinkActorHandoffCaptureResult TryCaptureOnStateLane<TState>(
        ZLinkSpotActorFrame frame,
        TState prepareState,
        Action<TState, ZLinkSpotActorFrame>? prepareCapture
    )
    {
        var capturesSourceIngress =
            _deferredJoinCapture || _sourcePhase == ZLinkActorSourceHandoffPhase.Capturing;
        var capturesSourceHold = capturesSourceIngress && _sourceCaptureSealed;
        var capturesTargetIngress =
            IsTargetAdmissionClosedLocked()
            || _canonicalMaintenanceDrain?.Admit is not null
                && _frames.LastOrDefault()?.Withdraw is not null;
        if (!capturesSourceIngress && !capturesTargetIngress)
            return ZLinkActorHandoffCaptureResult.NotSealed;
        // Record capture transitions only while a handoff owns ingress.
        diagnostic?.Invoke(
            $"capture_entry actor={actorId} src_ingress={capturesSourceIngress} "
                + $"tgt_ingress={capturesTargetIngress} direct={frame.RouteContext.IsDirectRoute} "
                + $"flags={frame.Flags} bound_route={frame.RouteContext.IsBoundSessionRoute} "
                + $"arrival={_arrivalIndex} kind={frame.Header.Kind} request_id={frame.RequestId}"
        );

        // A forwarded disconnect can arrive before the target installs its binding.
        // The Actor turn compares the original owner and generation after replay.
        if (!frame.RouteContext.IsDisconnectNotification)
        {
            if (!frame.RouteContext.IsDirectRoute)
            {
                // A bound request carries the Session's reply route across capture.
                // The source acknowledges ownership only after relay-ready (20).
                if (
                    !frame.RouteContext.IsBoundSessionRoute
                    || frame.RequestSource is not { } boundSource
                    || frame.SourceNodeGeneration == 0
                    || frame.SourceNodeRid != boundSource.NodeRid
                    || frame.SourceNodeGeneration != boundSource.NodeGeneration
                    || !ZLinkActorBoundSessionHandoffMetadata.TryDecode(
                        frame.ApplicationMetadata.Span,
                        out var boundSession
                    )
                    || boundSession.ActorId != actorId
                    || boundSession.ActorGeneration != frame.Actor.Generation
                    || boundSession.SessionRid != frame.SourceSessionRid
                )
                    throw new ZLinkActorHandoffRejectedException(
                        $"Actor '{actorId}' received a bound-session frame without "
                            + "an exact owner, binding, and accepted-sequence fence."
                    );
            }
            else if (
                frame.RequestSource is not { } source
                || frame.SourceNodeGeneration == 0
                || frame.SourceNodeRid != source.NodeRid
                || frame.SourceNodeGeneration != source.NodeGeneration
            )
                throw new ZLinkActorHandoffRejectedException(
                    $"Actor '{actorId}' cannot accept a direct request without "
                        + "an exact ingress request-source fence."
                );
        }
        prepareCapture?.Invoke(prepareState, frame);
        var captured = ZLinkActorHandoffFrames.Capture(frame, _arrivalIndex);
        var encodedBytes =
            !capturesSourceIngress
            && frame.RouteContext.IsDisconnectNotification
            && frame.RequestSource is null
                ? checked((long)captured.Header.Length + captured.Body.Length)
                : ZLinkActorHandoffFrames.CanonicalEncodedLength(captured, frame.Actor);
        if (capturesSourceIngress || capturesTargetIngress)
            captured = captured with { CanonicalEncodedLength = encodedBytes };
        if (
            capturesSourceIngress
            && !capturesSourceHold
            && !_sourceIngressAdmission.TryAcquire(encodedBytes)
        )
            return ZLinkActorHandoffCaptureResult.Full;
        if (capturesSourceHold && !_sourceHoldAdmission.TryAcquire(encodedBytes))
            return ZLinkActorHandoffCaptureResult.Full;
        try
        {
            if (capturesSourceHold)
                _sourceHoldFrames.Add(captured);
            else
                _frames.Add(captured);
            _arrivalIndex++;
            captured.TakeAcceptedSessionCompletion(frame);
            if (!capturesSourceIngress && _canonicalMaintenanceDrain?.Admit is { } admit)
                _ = admit(captured);
        }
        catch
        {
            captured.AcceptedSessionCompletion?.CompleteIfInHandoff();
            if (capturesSourceIngress && !capturesSourceHold)
                _sourceIngressAdmission.Release(encodedBytes);
            if (capturesSourceHold)
                _sourceHoldAdmission.Release(encodedBytes);
            throw;
        }
        diagnostic?.Invoke(
            $"handoff_backlog actor={actorId} arrival={_arrivalIndex - 1} kind={frame.Header.Kind} request_id={frame.RequestId} flags={frame.Flags}"
        );
        return ZLinkActorHandoffCaptureResult.Captured;
    }

    internal ZLinkActorHandoffIngressStateSnapshot ProjectArrivalIngress<TState>(
        ZLinkBackendActorRef? currentActor,
        ZLinkSpotActorFrame frame,
        TState prepareState,
        Action<TState, ZLinkSpotActorFrame>? prepareCapture
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var route = ResolveMessageFollowRouteOnStateLane(currentActor, frame.Actor);
                var capture =
                    route.Route == ZLinkActorFrameRoute.MessageFollow
                        ? ZLinkActorHandoffCaptureResult.NotSealed
                        : TryCaptureOnStateLane(frame, prepareState, prepareCapture);
                return new ZLinkActorHandoffIngressStateSnapshot(
                    capture,
                    BlocksLocalDispatchOnStateLane(),
                    route
                );
            })
        );
    }

    internal ZLinkActorHandoffIngressStateSnapshot ProjectDispatchIngress<TState>(
        ZLinkBackendActorRef? currentActor,
        ZLinkSpotActorFrame frame,
        bool allowCapture,
        TState prepareState,
        Action<TState, ZLinkSpotActorFrame>? prepareCapture
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var capture = allowCapture
                    ? TryCaptureOnStateLane(frame, prepareState, prepareCapture)
                    : ZLinkActorHandoffCaptureResult.NotSealed;
                var route = capture
                    is ZLinkActorHandoffCaptureResult.Captured
                        or ZLinkActorHandoffCaptureResult.Full
                    ? new ZLinkActorMessageFollowRouteResolution(ZLinkActorFrameRoute.Current, null)
                    : ResolveMessageFollowRouteOnStateLane(currentActor, frame.Actor);
                return new ZLinkActorHandoffIngressStateSnapshot(
                    capture,
                    BlocksLocalDispatchOnStateLane(),
                    route
                );
            })
        );
    }

    public ZLinkActorHandoffImportResult Import(ZLinkRemoteActorJoinRequest request)
    {
        var handoffId = request.HandoffId;
        if (string.IsNullOrWhiteSpace(handoffId))
            throw new InvalidOperationException("Actor handoff id must not be empty.");

        var imported = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _sourcePhase
                    is ZLinkActorSourceHandoffPhase.Capturing
                        or ZLinkActorSourceHandoffPhase.MessageFollowCommitted
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' cannot import while its source handoff is active."
                    );
                if (string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                {
                    if (
                        _joinRequest is null
                        || !ZLinkActorHandoffRequestIdentity.Matches(_joinRequest, request)
                    )
                        throw new InvalidOperationException(
                            $"Actor '{actorId}' handoff '{handoffId}' was retried with different commit data."
                        );
                    return (
                        false,
                        _preparation?.Task
                            ?? throw new InvalidOperationException(
                                $"Actor '{actorId}' handoff '{handoffId}' has no preparation result."
                            )
                    );
                }
                if (_targetPhase == ZLinkActorTargetHandoffPhase.Importing)
                {
                    //  Spec 15 §4.2: before the target CAS fixes a winner, a
                    //  later exact identity replaces an importing target. The
                    //  target-stage owner has already released its reservation
                    //  and transferred instance through the normal abort path;
                    //  clear this per-Actor import so Restore can install the
                    //  newer identity instead of reporting an already-active
                    //  handoff. Prepared is post-authority here, so it and every
                    //  later phase remain excluded as committed winners.
                    AbortImportLocked(
                        _handoffId!,
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.InvalidOperation,
                            $"Actor '{actorId}' target handoff was superseded by a newer identity."
                        )
                    );
                }
                else if (
                    _targetPhase
                    is ZLinkActorTargetHandoffPhase.AuthorityCommitted
                        or ZLinkActorTargetHandoffPhase.NotifyingJoined
                        or ZLinkActorTargetHandoffPhase.Prepared
                        or ZLinkActorTargetHandoffPhase.Replaying
                        or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                        or ZLinkActorTargetHandoffPhase.Failed
                        or ZLinkActorTargetHandoffPhase.Quarantined
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' already has an active handoff '{_handoffId}'."
                    );

                _handoffId = handoffId;
                _joinRequest = request;
                _preparation = new TaskCompletionSource<ZLinkRemoteActorJoinReply>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                ResetJoinedNotificationFlagsLocked();
                _targetCompletion = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _targetReplayCompletion = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _targetPhase = ZLinkActorTargetHandoffPhase.Importing;
                _sourceIngressAdmission.ReleaseAll();
                _sourceHoldAdmission.ReleaseAll();
                ClearFramesLocked(_frames);
                ClearFramesLocked(_sourceHoldFrames);
                _arrivalIndex = 0;
                foreach (
                    var frame in request.HandoffFrames.OrderBy(static frame => frame.ArrivalIndex)
                )
                {
                    _frames.Add(
                        frame with
                        {
                            ArrivalIndex = _arrivalIndex++,
                            CanonicalEncodedLength = 0,
                        }
                    );
                    diagnostic?.Invoke(
                        $"backlog_enqueued actor={actorId} arrival={_arrivalIndex - 1} request_id={frame.RequestId} flags={frame.Flags}"
                    );
                }
                _importedFrameCount = _frames.Count;
                _sourceTrailingImported = false;
                return (true, _preparation.Task);
            })
        );
        return new ZLinkActorHandoffImportResult(imported.Item1, imported.Item2);
    }

    // Direct legacy tests still exercise the historical out surface. Production callers use the
    // typed result above; this boundary owns no state and only projects that result.
    public bool Import(
        ZLinkRemoteActorJoinRequest request,
        out Task<ZLinkRemoteActorJoinReply> preparation
    )
    {
        var result = Import(request);
        preparation = result.Preparation;
        return result.OwnsImport;
    }

    internal void BeginCanonicalMaintenanceImport(
        string handoffId,
        IReadOnlyList<ZLinkActorHandoffFrame> frames
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(handoffId);
        ArgumentNullException.ThrowIfNull(frames);
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var adoptingPreparedRemoteJoin =
                    string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    && _targetPhase == ZLinkActorTargetHandoffPhase.Prepared;
                if (
                    string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    && _targetPhase
                        is ZLinkActorTargetHandoffPhase.Importing
                            or ZLinkActorTargetHandoffPhase.AuthorityCommitted
                            or ZLinkActorTargetHandoffPhase.Replaying
                            or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                            or ZLinkActorTargetHandoffPhase.Failed
                            or ZLinkActorTargetHandoffPhase.Completed
                )
                    return;
                if (
                    !adoptingPreparedRemoteJoin
                    && (
                        _sourcePhase
                            is ZLinkActorSourceHandoffPhase.Capturing
                                or ZLinkActorSourceHandoffPhase.MessageFollowCommitted
                        || _targetPhase
                            is ZLinkActorTargetHandoffPhase.Importing
                                or ZLinkActorTargetHandoffPhase.AuthorityCommitted
                                or ZLinkActorTargetHandoffPhase.NotifyingJoined
                                or ZLinkActorTargetHandoffPhase.Prepared
                                or ZLinkActorTargetHandoffPhase.Replaying
                                or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                                or ZLinkActorTargetHandoffPhase.Failed
                                or ZLinkActorTargetHandoffPhase.Quarantined
                    )
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' already has an active handoff transaction."
                    );
                _handoffId = handoffId;
                _joinRequest = null;
                _preparation = null;
                ResetJoinedNotificationFlagsLocked();
                _targetCompletion = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _targetReplayCompletion = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _canonicalMaintenanceDrain = null;
                _canonicalMaintenanceReplayReservations.Clear();
                _targetPhase = ZLinkActorTargetHandoffPhase.Importing;
                _sourceIngressAdmission.ReleaseAll();
                _sourceHoldAdmission.ReleaseAll();
                ClearFramesLocked(_frames);
                ClearFramesLocked(_sourceHoldFrames);
                long previousSequence = 0;
                try
                {
                    foreach (var frame in frames.OrderBy(static frame => frame.ArrivalIndex))
                    {
                        if (
                            frame.ArrivalIndex <= previousSequence
                            || frame.CanonicalEncodedLength <= 0
                        )
                            throw new ZLinkRelocationDataLostException(
                                $"Actor '{actorId}' canonical accepted sequence or size is invalid."
                            );
                        _frames.Add(frame);
                        previousSequence = frame.ArrivalIndex;
                    }
                }
                catch
                {
                    ClearFramesLocked(_frames);
                    _canonicalMaintenanceReplayReservations.Clear();
                    _handoffId = null;
                    _targetPhase = ZLinkActorTargetHandoffPhase.RolledBack;
                    throw;
                }
                _arrivalIndex = checked(previousSequence + 1);
                _importedFrameCount = _frames.Count;
                _sourceTrailingImported = true;
            })
        );
    }

    internal void SetPreparationForTesting(
        string handoffId,
        TaskCompletionSource<ZLinkRemoteActorJoinReply> preparation
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(handoffId);
        ArgumentNullException.ThrowIfNull(preparation);
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    !string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    || _targetPhase != ZLinkActorTargetHandoffPhase.Importing
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' handoff preparation can only be set for an importing handoff."
                    );
                _preparation = preparation;
                ResetJoinedNotificationFlagsLocked();
            })
        );
    }

    internal void AppendCanonicalMaintenanceImport(
        string handoffId,
        IReadOnlyList<ZLinkActorHandoffFrame> frames
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(handoffId);
        ArgumentNullException.ThrowIfNull(frames);
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    !string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    || _targetPhase != ZLinkActorTargetHandoffPhase.Importing
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' does not have the matching canonical import."
                    );
                var ordered = frames.OrderBy(static frame => frame.ArrivalIndex).ToArray();
                var expectedSequence = _arrivalIndex;
                foreach (var frame in ordered)
                {
                    if (frame.ArrivalIndex != expectedSequence || frame.CanonicalEncodedLength <= 0)
                        throw new ZLinkRelocationDataLostException(
                            $"Actor '{actorId}' canonical delta sequence or size is invalid."
                        );
                    expectedSequence++;
                }
                foreach (var frame in ordered)
                {
                    _frames.Add(frame);
                    _arrivalIndex++;
                }
                _importedFrameCount = _frames.Count;
            })
        );
    }

    internal void AppendPreparedImport(
        string handoffId,
        IReadOnlyList<ZLinkActorHandoffFrame> frames
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(handoffId);
        ArgumentNullException.ThrowIfNull(frames);
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    !string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    || _joinRequest is null
                    || _targetPhase != ZLinkActorTargetHandoffPhase.Importing
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' does not have the matching prepared import."
                    );
                foreach (var frame in frames.OrderBy(static frame => frame.ArrivalIndex))
                {
                    _frames.Add(
                        frame with
                        {
                            ArrivalIndex = _arrivalIndex++,
                            CanonicalEncodedLength = 0,
                        }
                    );
                    diagnostic?.Invoke(
                        $"backlog_enqueued actor={actorId} arrival={_arrivalIndex - 1} request_id={frame.RequestId} flags={frame.Flags}"
                    );
                }
                _importedFrameCount = _frames.Count;
            })
        );
    }

    public void CompleteJoinedNotification(string handoffId, ZLinkRemoteActorJoinReply reply)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' handoff joined notification is not active."
                    );
                if (_targetPhase == ZLinkActorTargetHandoffPhase.NotifyingJoined)
                {
                    _joinedNotificationCompleted = true;
                    _targetPhase = ZLinkActorTargetHandoffPhase.Prepared;
                    _preparation?.TrySetResult(reply);
                    return;
                }
                if (
                    _targetPhase == ZLinkActorTargetHandoffPhase.Replaying
                    && _joinedNotificationInFlight
                )
                {
                    _joinedNotificationInFlight = false;
                    _joinedNotificationCompleted = true;
                    _preparation?.TrySetResult(reply);
                    return;
                }
                throw new InvalidOperationException(
                    $"Actor '{actorId}' handoff joined notification is not active."
                );
            })
        );
    }

    internal bool TryBeginSourceMembershipLeave(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    // A joined callback can finish a newer handoff before the older
                    // committed join submits its source leave. On receipt,
                    // ZLinkActorSessionRegistry.ObserveSourceMembership consumes the
                    // matching notice once for that older handoff.
                    return true;
                if (
                    _sourceMembershipLeaveSubmitted
                    || _targetPhase == ZLinkActorTargetHandoffPhase.Failed
                )
                    return false;
                _sourceMembershipLeaveSubmitted = true;
                return true;
            })
        );
    }

    internal bool IsTargetFailed(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
                string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                && _targetPhase == ZLinkActorTargetHandoffPhase.Failed
            )
        );
    }

    internal bool IsImportedReplayPrepared(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
                string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                && _sourceTrailingImported
                && _targetPhase
                    is ZLinkActorTargetHandoffPhase.Replaying
                        or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                        or ZLinkActorTargetHandoffPhase.Completed
            )
        );
    }

    private void ResetJoinedNotificationFlagsLocked()
    {
        _joinedNotificationInFlight = false;
        _joinedNotificationCompleted = false;
        _sourceMembershipLeaveSubmitted = false;
    }

    public Task<ZLinkRemoteActorJoinReply> WaitForPreparationAsync(
        string handoffId,
        CancellationToken cancellationToken
    )
    {
        Task<ZLinkRemoteActorJoinReply> preparation;
        preparation = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    !string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    || _preparation is null
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' does not have an active handoff preparation."
                    );
                preparation = _preparation.Task;
                return preparation;
            })
        );
        return preparation.WaitAsync(cancellationToken);
    }

    public void MarkAuthorityCommitted(
        string handoffId,
        ulong sourceObjectGeneration,
        ulong targetObjectGeneration
    )
    {
        if (sourceObjectGeneration == 0 || targetObjectGeneration != sourceObjectGeneration)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{actorId}' target changed ObjectGeneration during handoff."
            );

        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    !string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    || _targetPhase != ZLinkActorTargetHandoffPhase.Importing
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' cannot commit authority for an inactive handoff."
                    );
                _targetPhase = ZLinkActorTargetHandoffPhase.AuthorityCommitted;
            })
        );
    }

    public bool IsAuthorityCommitted(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
                string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                && _targetPhase
                    is ZLinkActorTargetHandoffPhase.AuthorityCommitted
                        or ZLinkActorTargetHandoffPhase.NotifyingJoined
                        or ZLinkActorTargetHandoffPhase.Prepared
                        or ZLinkActorTargetHandoffPhase.Replaying
                        or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                        or ZLinkActorTargetHandoffPhase.Failed
                        or ZLinkActorTargetHandoffPhase.Completed
            )
        );
    }

    public bool TryBeginJoinedNotification(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' cannot notify an inactive handoff."
                    );
                if (_targetPhase == ZLinkActorTargetHandoffPhase.AuthorityCommitted)
                {
                    _targetPhase = ZLinkActorTargetHandoffPhase.NotifyingJoined;
                    return true;
                }
                if (
                    _targetPhase == ZLinkActorTargetHandoffPhase.Replaying
                    && !_joinedNotificationInFlight
                    && !_joinedNotificationCompleted
                )
                {
                    _joinedNotificationInFlight = true;
                    return true;
                }
                return false;
            })
        );
    }

    public bool IsJoinedNotificationCompleted(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
                string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                && _joinedNotificationCompleted
            )
        );
    }

    public void RetryJoinedNotification(string handoffId)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    return;
                if (_targetPhase == ZLinkActorTargetHandoffPhase.NotifyingJoined)
                {
                    _targetPhase = ZLinkActorTargetHandoffPhase.AuthorityCommitted;
                    return;
                }
                if (
                    _targetPhase == ZLinkActorTargetHandoffPhase.Replaying
                    && _joinedNotificationInFlight
                )
                    _joinedNotificationInFlight = false;
            })
        );
    }

    public bool FailJoinedNotification(string handoffId, ZLinkRemoteActorJoinReply reply)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' cannot fail an inactive handoff."
                    );
                if (_targetPhase == ZLinkActorTargetHandoffPhase.Failed)
                    return false;
                if (
                    _targetPhase
                        is not (
                            ZLinkActorTargetHandoffPhase.AuthorityCommitted
                            or ZLinkActorTargetHandoffPhase.NotifyingJoined
                        )
                    && !(
                        _targetPhase == ZLinkActorTargetHandoffPhase.Replaying
                        && !_joinedNotificationCompleted
                    )
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' handoff joined notification cannot become terminally failed."
                    );
                ResetJoinedNotificationFlagsLocked();
                _targetPhase = ZLinkActorTargetHandoffPhase.Failed;
                _preparation?.TrySetResult(reply);
                _targetCompletion?.TrySetException(
                    new InvalidOperationException(
                        $"Actor '{actorId}' target handoff '{handoffId}' failed."
                    )
                );
                _targetReplayCompletion?.TrySetException(
                    new InvalidOperationException(
                        $"Actor '{actorId}' target handoff '{handoffId}' failed."
                    )
                );
                _deferredJoinAwaitingTarget = false;
                ClearFramesLocked(_frames);
                ClearFramesLocked(_sourceHoldFrames);
                _importedFrameCount = 0;
                _sourceTrailingImported = false;
                _canonicalMaintenanceReplayReservations.Clear();
                return true;
            })
        );
    }

    public void RejectPreparation(string handoffId, ZLinkRemoteActorJoinReply reply)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    return;
                if (
                    _targetPhase
                    is not (
                        ZLinkActorTargetHandoffPhase.Importing
                        or ZLinkActorTargetHandoffPhase.AuthorityCommitted
                        or ZLinkActorTargetHandoffPhase.NotifyingJoined
                        or ZLinkActorTargetHandoffPhase.Prepared
                        or ZLinkActorTargetHandoffPhase.Replaying
                        or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                        or ZLinkActorTargetHandoffPhase.Quarantined
                    )
                )
                    return;
                _preparation?.TrySetResult(reply);
            })
        );
    }

    public bool IsKnown(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() => string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
        );
    }

    public bool IsQuarantined(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
                _targetPhase == ZLinkActorTargetHandoffPhase.Quarantined
                && string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
            )
        );
    }

    public void Quarantine(string handoffId)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    _targetPhase = ZLinkActorTargetHandoffPhase.Quarantined;
            })
        );
    }

    public void AbortImport(string handoffId)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    return;
                AbortImportLocked(handoffId);
            })
        );
    }

    private void AbortImportLocked(string handoffId, Exception? preparationFailure = null)
    {
        if (preparationFailure is not null)
            _preparation?.TrySetException(preparationFailure);
        _targetCompletion?.TrySetException(
            new InvalidOperationException(
                $"Actor '{actorId}' target handoff '{handoffId}' was aborted."
            )
        );
        _targetReplayCompletion?.TrySetException(
            new InvalidOperationException(
                $"Actor '{actorId}' target handoff '{handoffId}' was aborted."
            )
        );
        _deferredJoinAwaitingTarget = false;
        _sourceIngressAdmission.ReleaseAll();
        _sourceHoldAdmission.ReleaseAll();
        ClearFramesLocked(_frames);
        ClearFramesLocked(_sourceHoldFrames);
        _importedFrameCount = 0;
        _sourceTrailingImported = false;
        _handoffId = null;
        _joinRequest = null;
        _targetPhase = ZLinkActorTargetHandoffPhase.RolledBack;
        _preparation = null;
        ResetJoinedNotificationFlagsLocked();
        _targetCompletion = null;
        _targetReplayCompletion = null;
        _canonicalMaintenanceDrain = null;
        _canonicalMaintenanceReplayReservations.Clear();
    }

    public void Complete(string handoffId)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' cannot complete an inactive handoff."
                    );
                if (TryCompleteTargetHandoffLocked(handoffId))
                    return;
                throw new InvalidOperationException(
                    $"Actor '{actorId}' cannot complete before target replay drains."
                );
            })
        );
    }

    internal bool TryCompleteTransferredActorReplay(
        string handoffId,
        ZLinkFrameworkErrorKind? failure = null
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!string.Equals(_handoffId, handoffId, StringComparison.Ordinal))
                    return false;
                return TryCompleteTargetHandoffLocked(handoffId, failure);
            })
        );
    }

    internal void OpenTransferredActorDispatch(string handoffId)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    !string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    || !TryOpenTargetDispatchLocked()
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' has no dispatch to open."
                    );
            })
        );
    }

    private bool TryCompleteTargetHandoffLocked(
        string handoffId,
        ZLinkFrameworkErrorKind? failure = null
    )
    {
        if (!TryOpenTargetDispatchLocked())
            return false;
        ReleaseTargetCompletionLocked(handoffId, failure);
        return true;
    }

    private bool TryOpenTargetDispatchLocked()
    {
        if (_targetPhase == ZLinkActorTargetHandoffPhase.Completed)
        {
            if (_frames.Count == 0)
                _canonicalMaintenanceDrain = null;
            _canonicalMaintenanceReplayReservations.Clear();
            _targetReplayCompletion?.TrySetResult();
            return true;
        }
        if (
            (
                _targetPhase != ZLinkActorTargetHandoffPhase.Replaying
                || (_frames.Count != 0 && _canonicalMaintenanceDrain?.Admit is null)
            )
            && _targetPhase != ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
        )
            return false;

        // FIFO admission and the target phase share this state turn. Remaining
        // frames already belong to the mailbox; late ingress follows that
        // prefix until its last unstarted record is claimed.
        _targetPhase = ZLinkActorTargetHandoffPhase.Completed;
        _sourceTrailingImported = false;
        _canonicalMaintenanceReplayReservations.Clear();
        _targetReplayCompletion?.TrySetResult();
        return true;
    }

    private void ReleaseTargetCompletionLocked(
        string handoffId,
        ZLinkFrameworkErrorKind? failure = null
    )
    {
        if (_deferredJoinAwaitingTarget)
        {
            _deferredJoinAwaitingTarget = false;
            BeginDeferredJoinCaptureLocked();
            diagnostic?.Invoke(
                $"deferred_join_capture_started_after_target actor={actorId} "
                    + $"handoff={handoffId}"
            );
        }
        if (failure is { } kind)
            _targetCompletion?.TrySetException(
                new ZLinkFrameworkException(kind, "Target relocation cleanup stopped.")
            );
        else
            _targetCompletion?.TrySetResult();
    }

    public IReadOnlyList<ZLinkActorHandoffFrame> SnapshotFrames()
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_sourcePhase != ZLinkActorSourceHandoffPhase.Capturing)
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' source handoff capture is not active."
                    );
                return _frames.ToArray();
            })
        );
    }

    internal void SealCapture()
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!CanSealCaptureLocked())
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' source handoff capture cannot be sealed."
                    );
                _sourceCaptureSealed = true;
            })
        );
    }

    /// <summary>
    /// Seals capture and attaches the relocation unit's SafeToShutdown
    /// obligation token (spec 30 §11) in the same locked transition, so no
    /// window exists between "sealed" and "counted" where a status read
    /// could observe SafeToShutdown=true for an obligation the seal just
    /// created, and no abort/reset racing the attach can leak the token —
    /// a seal that throws disposes it immediately instead of orphaning it.
    /// </summary>
    internal void SealCapture(
        IDisposable shutdownToken,
        Action? releaseSourceMembershipNotice = null
    ) => AwaitStateLane(SealCaptureAsync(shutdownToken, releaseSourceMembershipNotice));

    internal async ValueTask SealCaptureAsync(
        IDisposable shutdownToken,
        Action? releaseSourceMembershipNotice,
        Func<ValueTask>? registerSourceMembershipNotice = null
    )
    {
        ArgumentNullException.ThrowIfNull(shutdownToken);
        var registration = await _lane
            .RunAsync<ValueTask>(() =>
            {
                if (!CanSealCaptureLocked())
                {
                    shutdownToken.Dispose();
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' source handoff capture cannot be sealed."
                    );
                }
                _sourceCaptureSealed = true;
                _releaseSourceMembershipNotice = releaseSourceMembershipNotice;
                SetPendingShutdownToken(shutdownToken);
                // Submit on this turn so an abort queues release after registration.
                return registerSourceMembershipNotice?.Invoke() ?? ValueTask.CompletedTask;
            })
            .ConfigureAwait(false);
        await registration.ConfigureAwait(false);
    }

    //  Shared by both SealCapture overloads: a capture may be sealed exactly
    //  once, and only while still in progress. Caller must run on this state lane.
    private bool CanSealCaptureLocked() =>
        _sourcePhase == ZLinkActorSourceHandoffPhase.Capturing && !_sourceCaptureSealed;

    internal ZLinkActorHandoffCommitBoundary FreezeCaptureCommitBoundary()
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _sourcePhase != ZLinkActorSourceHandoffPhase.Capturing
                    || !_sourceCaptureSealed
                    || _sourceCommittedFrameCount >= 0
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' source commit boundary cannot be frozen."
                    );
                var frames = _frames
                    .Concat(_sourceHoldFrames)
                    .OrderBy(static frame => frame.ArrivalIndex)
                    .ToArray();
                _sourceCommittedFrameCount = frames.Length;
                _sourceCommittedHoldCount = _sourceHoldFrames.Count;
                return new ZLinkActorHandoffCommitBoundary(
                    frames,
                    checked((ulong)frames.Length),
                    _sourceHoldAdmission.RemainingRecordCapacity,
                    _sourceHoldAdmission.RemainingByteCapacity
                );
            })
        );
    }

    /// <param name="duration">
    /// The Message Follow route lifetime — this source's clock measures S4
    /// (route removable) as this long after cutover (spec 30 §11).
    /// </param>
    /// <param name="retransmissionWindow">
    /// The cutover retransmission window (spec 28 §4.4/30 §11). SafeToShutdown
    /// requires both S4 and this window to have elapsed, so the obligation
    /// release waits <c>max(duration, retransmissionWindow)</c> from cutover.
    /// The route_convergence metric is unaffected and still
    /// measures S1→S4 alone (spec 25 §5).
    /// </param>
    public IReadOnlyList<ZLinkActorHandoffFrame> CutoverCaptureToMessageFollow(
        int committedFrameCount,
        ZLinkBackendActorRef sourceActor,
        ZLinkBackendActorRef targetActor,
        string targetMeshName,
        ulong sourceNodeGeneration,
        ulong targetNodeGeneration,
        ulong sourceAuthorityOwnerGeneration,
        ulong? targetAuthorityOwnerGeneration,
        ulong sourceOwnerLeaseGeneration,
        ulong targetOwnerLeaseGeneration,
        TimeSpan duration,
        TimeSpan retransmissionWindow = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(targetMeshName);
        if (
            sourceNodeGeneration == 0
            || targetNodeGeneration == 0
            || sourceAuthorityOwnerGeneration == 0
            || sourceAuthorityOwnerGeneration > long.MaxValue
            || targetAuthorityOwnerGeneration is 0 or > long.MaxValue
            || targetAuthorityOwnerGeneration <= sourceAuthorityOwnerGeneration
            || sourceOwnerLeaseGeneration == 0
            || targetOwnerLeaseGeneration == 0
        )
            throw new ArgumentOutOfRangeException(
                nameof(targetAuthorityOwnerGeneration),
                "Actor Message Follow requires an exact committed source-to-target authority fence."
            );
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_sourcePhase != ZLinkActorSourceHandoffPhase.Capturing)
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' does not have an active source handoff capture."
                    );
                if (
                    committedFrameCount < 0
                    || (!_sourceCaptureSealed && committedFrameCount > _frames.Count)
                    || (
                        _sourceCaptureSealed
                        && (
                            _sourceCommittedFrameCount < 0
                            || committedFrameCount != _sourceCommittedFrameCount
                        )
                    )
                )
                    throw new ArgumentOutOfRangeException(nameof(committedFrameCount));

                _messageFollowExpiry?.Cancel();
                _messageFollowExpiry = null;
                // A null target fence is the source settlement's §10 decision
                // to commit without Follow after a subsequent move.
                _messageFollowRoute = targetAuthorityOwnerGeneration is { } targetGeneration
                    ? new ZLinkActorMessageFollowRoute(
                        sourceActor,
                        targetActor,
                        targetMeshName,
                        sourceNodeGeneration,
                        targetNodeGeneration,
                        sourceAuthorityOwnerGeneration,
                        targetGeneration,
                        sourceOwnerLeaseGeneration,
                        targetOwnerLeaseGeneration,
                        new ZLinkActorMessageFollowLease(timeProvider, duration)
                    )
                    : null;
                _staleSourceActor = sourceActor;
                _sourcePhase = ZLinkActorSourceHandoffPhase.MessageFollowCommitted;
                _sourceCaptureSealed = true;
                _sourceIngressAdmission.ReleaseAll();
                _sourceHoldAdmission.ReleaseAll();
                if (_messageFollowRoute is not null)
                    diagnostic?.Invoke(
                        $"message_follow_registered source_rid={sourceActor.NodeRid} "
                            + $"target_rid={targetActor.NodeRid} entries=1"
                    );
                var trailing = _frames
                    .Skip(Math.Min(committedFrameCount, _frames.Count))
                    .Concat(_sourceHoldFrames.Skip(_sourceCommittedHoldCount))
                    .OrderBy(static frame => frame.ArrivalIndex)
                    .ToArray();
                ClearFramesLocked(_frames);
                ClearFramesLocked(_sourceHoldFrames);
                var expiry = new CancellationTokenSource();
                _messageFollowExpiry = expiry;
                //  S1 (spec 25 §5): the cutover submit terminal this class
                //  observes. Taken from timeProvider so it is source-local
                //  and deterministic under a fake clock in tests.
                var committedAt =
                    _messageFollowRoute?.Lease.CommittedAt ?? timeProvider.GetTimestamp();
                var followDuration = _messageFollowRoute is null ? TimeSpan.Zero : duration;
                using (ExecutionContext.SuppressFlow())
                {
                    _ = Task.Run(() =>
                        RemoveMessageFollowRouteAfterDelayAsync(
                            followDuration,
                            retransmissionWindow,
                            committedAt,
                            expiry
                        )
                    );
                }
                return trailing;
            })
        );
    }

    public IReadOnlyList<ZLinkActorHandoffFrame> PrepareImportedReplay(
        IReadOnlyList<ZLinkActorHandoffFrame> sourceTrailingFrames
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _targetPhase == ZLinkActorTargetHandoffPhase.Completed
                    && sourceTrailingFrames.Count == 0
                )
                    return [];
                if (
                    _targetPhase
                    is not (
                        ZLinkActorTargetHandoffPhase.Importing
                        or ZLinkActorTargetHandoffPhase.AuthorityCommitted
                        or ZLinkActorTargetHandoffPhase.Prepared
                        or ZLinkActorTargetHandoffPhase.Replaying
                    )
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' does not have a target handoff to replay."
                    );
                _targetPhase = ZLinkActorTargetHandoffPhase.Replaying;
                if (!_sourceTrailingImported)
                {
                    var trailing = sourceTrailingFrames
                        .OrderBy(static frame => frame.ArrivalIndex)
                        .Select(static frame => frame with { CanonicalEncodedLength = 0 })
                        .ToArray();
                    var trailingStart = _importedFrameCount;
                    _frames.InsertRange(_importedFrameCount, trailing);
                    for (var index = 0; index < _frames.Count; index++)
                        _frames[index] = _frames[index] with { ArrivalIndex = index };
                    for (var index = trailingStart; index < _frames.Count; index++)
                    {
                        var frame = _frames[index];
                        diagnostic?.Invoke(
                            $"backlog_enqueued actor={actorId} arrival={frame.ArrivalIndex} request_id={frame.RequestId} flags={frame.Flags}"
                        );
                    }
                    _arrivalIndex = _frames.Count;
                    _sourceTrailingImported = true;
                    _importedFrameCount = 0;
                }

                return _frames.ToArray();
            })
        );
    }

    internal IReadOnlyList<ZLinkActorHandoffFrame> PrepareCanonicalMaintenanceReplay(
        string handoffId
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    !string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    || _targetPhase
                        is not (
                            ZLinkActorTargetHandoffPhase.AuthorityCommitted
                            or ZLinkActorTargetHandoffPhase.Replaying
                            or ZLinkActorTargetHandoffPhase.Completed
                        )
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' has no committed canonical maintenance import."
                    );
                if (_targetPhase == ZLinkActorTargetHandoffPhase.Completed)
                    return [];
                _targetPhase = ZLinkActorTargetHandoffPhase.Replaying;
                return _frames.ToArray();
            })
        );
    }

    internal bool IsTargetDispatchOpen(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
                string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                && _targetPhase == ZLinkActorTargetHandoffPhase.Completed
            )
        );
    }

    internal bool IsCanonicalMaintenanceHandoff(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                // Canonical maintenance imports do not have a remote join request.
                // That identity keeps recovery from starting a second replay of the
                // same durable accepted journal.
                return string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    && _joinRequest is null
                    && _sourceTrailingImported
                    && _targetPhase
                        is ZLinkActorTargetHandoffPhase.Importing
                            or ZLinkActorTargetHandoffPhase.AuthorityCommitted
                            or ZLinkActorTargetHandoffPhase.NotifyingJoined
                            or ZLinkActorTargetHandoffPhase.Prepared
                            or ZLinkActorTargetHandoffPhase.Replaying
                            or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                            or ZLinkActorTargetHandoffPhase.Completed;
            })
        );
    }

    internal Task WaitForTargetReplayCompletionAsync(CancellationToken cancellationToken)
    {
        Task completion;
        completion = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_targetPhase == ZLinkActorTargetHandoffPhase.Completed)
                    return Task.CompletedTask;
                completion =
                    _targetReplayCompletion?.Task
                    ?? throw new InvalidOperationException(
                        $"Actor '{actorId}' target handoff has no replay completion boundary."
                    );
                return completion;
            })
        );
        return completion.WaitAsync(cancellationToken);
    }

    internal bool TryOpenCanonicalMaintenanceAdmission(
        string handoffId,
        long queuedThroughArrivalIndex
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    !string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    || _targetPhase != ZLinkActorTargetHandoffPhase.Replaying
                )
                    return false;
                if (_frames.Any(frame => frame.ArrivalIndex > queuedThroughArrivalIndex))
                    return false;
                _targetPhase = ZLinkActorTargetHandoffPhase.AdmissionOpenDraining;
                return true;
            })
        );
    }

    internal void ReserveCanonicalMaintenanceTrailingAndOpenAdmission(
        string handoffId,
        long queuedThroughArrivalIndex,
        Action<ZLinkActorHandoffFrame> reserveReplay
    )
    {
        ReserveCanonicalMaintenanceTrailing(
            handoffId,
            queuedThroughArrivalIndex,
            reserveReplay,
            openAdmission: true
        );
    }

    internal IReadOnlyList<Task> ReserveCanonicalMaintenanceTrailingAndOpenAdmission(
        string handoffId,
        long queuedThroughArrivalIndex,
        Func<ZLinkActorHandoffFrame, Task> reserveReplay
    )
    {
        return ReserveCanonicalMaintenanceTrailing(
            handoffId,
            queuedThroughArrivalIndex,
            reserveReplay,
            openAdmission: true
        );
    }

    internal void ReserveCanonicalMaintenanceTrailing(
        string handoffId,
        long queuedThroughArrivalIndex,
        Action<ZLinkActorHandoffFrame> reserveReplay
    )
    {
        ReserveCanonicalMaintenanceTrailing(
            handoffId,
            queuedThroughArrivalIndex,
            reserveReplay,
            openAdmission: false
        );
    }

    internal IReadOnlyList<Task> ReserveCanonicalMaintenanceTrailing(
        string handoffId,
        long queuedThroughArrivalIndex,
        Func<ZLinkActorHandoffFrame, Task> reserveReplay
    )
    {
        return ReserveCanonicalMaintenanceTrailing(
            handoffId,
            queuedThroughArrivalIndex,
            reserveReplay,
            openAdmission: false
        );
    }

    private void ReserveCanonicalMaintenanceTrailing(
        string handoffId,
        long queuedThroughArrivalIndex,
        Action<ZLinkActorHandoffFrame> reserveReplay,
        bool openAdmission
    )
    {
        _ = ReserveCanonicalMaintenanceTrailing(
            handoffId,
            queuedThroughArrivalIndex,
            frame =>
            {
                reserveReplay(frame);
                return Task.CompletedTask;
            },
            openAdmission
        );
    }

    private IReadOnlyList<Task> ReserveCanonicalMaintenanceTrailing(
        string handoffId,
        long queuedThroughArrivalIndex,
        Func<ZLinkActorHandoffFrame, Task> reserveReplay,
        bool openAdmission
    )
    {
        ArgumentNullException.ThrowIfNull(reserveReplay);
        var claimed = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    !string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    || _targetPhase != ZLinkActorTargetHandoffPhase.Replaying
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' cannot open canonical maintenance admission."
                    );
                var trailing = _frames
                    .Where(frame => frame.ArrivalIndex > queuedThroughArrivalIndex)
                    // Frames relayed by the previous owner were accepted before
                    // the authority cutover. They must reserve execution before
                    // direct ingress that observed the new owner, even when the
                    // network delivers the direct frame first.
                    .OrderBy(frame => RelocationQueueGroup(frame, queuedThroughArrivalIndex))
                    .ThenBy(static frame => frame.ArrivalIndex)
                    .ToArray();
                // ACK removes the frame before DispatchReplayAsync necessarily
                // finishes its post-handler reconciliation. Keep every reserved
                // task in the drain until the whole replay completes so a retry
                // cannot mistake an ACKed but still-running dispatch for durable
                // completion.
                var reservations = _canonicalMaintenanceReplayReservations
                    .OrderBy(static reservation => reservation.Key)
                    .Where(static reservation => reservation.Value is not null)
                    .Select(static reservation => reservation.Value!)
                    .ToList();
                var claimedFrames = new List<ZLinkActorHandoffFrame>();
                foreach (var frame in trailing)
                {
                    if (
                        _canonicalMaintenanceReplayReservations.TryGetValue(
                            frame.ArrivalIndex,
                            out _
                        )
                    )
                        continue;

                    _canonicalMaintenanceReplayReservations.Add(frame.ArrivalIndex, null);
                    claimedFrames.Add(frame);
                }
                if (openAdmission)
                {
                    // Once every preserved frame has claimed its mailbox position,
                    // direct target ingress observes the same open-admission state
                    // that followed the original atomic reservation block. The
                    // caller-owned reservation callback runs outside this lane.
                    _targetPhase = ZLinkActorTargetHandoffPhase.AdmissionOpenDraining;
                }
                return (Reservations: reservations, ClaimedFrames: claimedFrames);
            })
        );

        var completedReservations = new List<(long ArrivalIndex, Task Task)>();
        try
        {
            foreach (var frame in claimed.ClaimedFrames)
            {
                var reservation =
                    reserveReplay(frame)
                    ?? throw new InvalidOperationException(
                        $"Actor '{actorId}' replay reservation returned no completion task."
                    );
                completedReservations.Add((frame.ArrivalIndex, reservation));
            }
        }
        catch
        {
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    foreach (var (arrivalIndex, reservation) in completedReservations)
                    {
                        if (
                            _canonicalMaintenanceReplayReservations.TryGetValue(
                                arrivalIndex,
                                out var claim
                            ) && claim is null
                        )
                            _canonicalMaintenanceReplayReservations[arrivalIndex] = reservation;
                    }
                    foreach (var frame in claimed.ClaimedFrames)
                    {
                        if (
                            _canonicalMaintenanceReplayReservations.TryGetValue(
                                frame.ArrivalIndex,
                                out var claim
                            ) && claim is null
                        )
                            _canonicalMaintenanceReplayReservations.Remove(frame.ArrivalIndex);
                    }
                })
            );
            throw;
        }

        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                foreach (var (arrivalIndex, reservation) in completedReservations)
                {
                    if (
                        _canonicalMaintenanceReplayReservations.TryGetValue(
                            arrivalIndex,
                            out var claim
                        ) && claim is null
                    )
                        _canonicalMaintenanceReplayReservations[arrivalIndex] = reservation;
                }
                claimed.Reservations.AddRange(
                    completedReservations.Select(static reservation => reservation.Task)
                );
                return claimed.Reservations;
            })
        );
    }

    internal Task? GetCanonicalMaintenanceDrain(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
                string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    ? _canonicalMaintenanceDrain?.Terminal
                    : null
            )
        );
    }

    internal bool TryCompleteCanonicalMaintenanceReplay(string handoffId)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    !string.Equals(_handoffId, handoffId, StringComparison.Ordinal)
                    || _targetPhase != ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                    || _frames.Count != 0
                )
                    return false;
                _targetPhase = ZLinkActorTargetHandoffPhase.Completed;
                _sourceTrailingImported = false;
                _canonicalMaintenanceReplayReservations.Clear();
                _targetReplayCompletion?.TrySetResult();
                ReleaseTargetCompletionLocked(handoffId);
                return true;
            })
        );
    }

    public IReadOnlyList<ZLinkActorHandoffFrame> SnapshotFinalReplay()
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_targetPhase == ZLinkActorTargetHandoffPhase.Completed)
                    return [];
                if (
                    _targetPhase
                    is not (
                        ZLinkActorTargetHandoffPhase.Replaying
                        or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                    )
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' target handoff replay is not active."
                    );
                return _frames.ToArray();
            })
        );
    }

    public void AcknowledgeReplayedFrame()
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _targetPhase
                    is not (
                        ZLinkActorTargetHandoffPhase.Replaying
                        or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                    )
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' cannot acknowledge replay outside target replay."
                    );
                if (_frames.Count == 0)
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' does not have a handoff frame to acknowledge."
                    );
                _frames.RemoveAt(0);
            })
        );
    }

    internal void AcknowledgeReplayedFrame(long arrivalIndex)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _targetPhase
                    is not (
                        ZLinkActorTargetHandoffPhase.Replaying
                        or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                    )
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' cannot acknowledge replay outside target replay."
                    );
                var index = _frames.FindIndex(frame => frame.ArrivalIndex == arrivalIndex);
                if (index < 0)
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' does not have replay frame '{arrivalIndex}' to acknowledge."
                    );
                _frames.RemoveAt(index);
            })
        );
    }

    internal void AcknowledgeCanonicalReplayThrough(ulong acceptedSequence)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _targetPhase
                    is not (
                        ZLinkActorTargetHandoffPhase.Replaying
                        or ZLinkActorTargetHandoffPhase.AdmissionOpenDraining
                    )
                )
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' cannot acknowledge canonical replay outside target replay."
                    );
                while (
                    _frames.Count != 0
                    && checked((ulong)_frames[0].ArrivalIndex) <= acceptedSequence
                )
                {
                    _frames.RemoveAt(0);
                }
            })
        );
    }

    public void AbortCapture(Func<ZLinkActorHandoffFrame, Task, Task> admit)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var frames = BeginAbortCaptureRestoreCore();
                AdmitRestoredSourceFramesCore(frames, admit);
                CompleteAbortCaptureRestoreCore();
            })
        );
    }

    // Completion means the original FIFO owns every record, not that its
    // handlers ran. Keep acknowledgement on the same lane as that transfer.
    private void AdmitRestoredSourceFramesCore(
        IReadOnlyList<ZLinkActorHandoffFrame> frames,
        Func<ZLinkActorHandoffFrame, Task, Task> admit
    )
    {
        var retained =
            _sourcePhase == ZLinkActorSourceHandoffPhase.Idle
                ? _canonicalMaintenanceDrain?.Admit
                : null;
        var previous = _canonicalMaintenanceDrain?.Terminal;
        var start = _sourceCompletion?.Task ?? Task.CompletedTask;
        var admitted = new List<ZLinkActorHandoffFrame>();
        var terminals = new List<Task>();
        try
        {
            foreach (var frame in frames)
            {
                if (retained is not null && frame.Withdraw is not null)
                    continue;
                var terminal = retained is null ? admit(frame, start) : retained(frame);
                ObserveTerminal(terminal);
                if (_sourcePhase == ZLinkActorSourceHandoffPhase.AbortRestoring)
                    AcknowledgeAbortRestoreEnqueuedCore(frame.ArrivalIndex);
                else
                {
                    ReleaseSourceReservation(_sourceIngressAdmission, frame);
                    if (retained is null)
                        _frames.Remove(frame);
                    else
                        frame.CanonicalEncodedLength = 0;
                }
                if (retained is null && frame.Withdraw is not null)
                {
                    frame.CanonicalEncodedLength = 0;
                    admitted.Add(frame);
                    terminals.Add(terminal);
                }
            }
        }
        finally
        {
            // An accepted, unstarted source record uses the same durable
            // prefix owner as a target record. A subsequent Join can withdraw
            // and capture it, including after a partial restore was refused.
            if (admitted.Count != 0)
            {
                _frames.AddRange(admitted);
                if (previous is not null)
                    terminals.Add(previous);
                var terminal = Task.WhenAll(terminals);
                ObserveTerminal(terminal);
                _canonicalMaintenanceDrain = new DurablePrefix(
                    terminal,
                    frame => admit(frame, Task.CompletedTask)
                );
            }
        }
    }

    private static void ObserveTerminal(Task terminal) =>
        _ = terminal.ContinueWith(
            static task =>
            {
                _ = task.Exception;
            },
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted,
            TaskScheduler.Default
        );

    internal IReadOnlyList<ZLinkActorHandoffFrame> BeginAbortCaptureRestore()
    {
        return AwaitStateLane(_lane.RunAsync(BeginAbortCaptureRestoreCore));
    }

    private IReadOnlyList<ZLinkActorHandoffFrame> BeginAbortCaptureRestoreCore()
    {
        if (
            _sourcePhase
            is not (
                ZLinkActorSourceHandoffPhase.Capturing
                or ZLinkActorSourceHandoffPhase.AbortRestoring
            )
        )
            throw new InvalidOperationException(
                $"Actor '{actorId}' does not have an abortable source handoff."
            );
        _sourcePhase = ZLinkActorSourceHandoffPhase.AbortRestoring;
        return _frames
            .Concat(_sourceHoldFrames)
            .Where(static frame => frame.Withdraw is null)
            .OrderBy(static frame => frame.ArrivalIndex)
            .ToArray();
    }

    internal void AcknowledgeAbortRestoreEnqueued(long arrivalIndex)
    {
        AwaitStateLane(_lane.RunAsync(() => AcknowledgeAbortRestoreEnqueuedCore(arrivalIndex)));
    }

    private void AcknowledgeAbortRestoreEnqueuedCore(long arrivalIndex)
    {
        if (_sourcePhase != ZLinkActorSourceHandoffPhase.AbortRestoring)
            throw new InvalidOperationException(
                $"Actor '{actorId}' does not have an active abort restore."
            );
        var sourceIndex =
            _frames.Count == 0
                ? -1
                : _frames.FindIndex(frame => frame.ArrivalIndex == arrivalIndex);
        var holdIndex =
            _sourceHoldFrames.Count == 0
                ? -1
                : _sourceHoldFrames.FindIndex(frame => frame.ArrivalIndex == arrivalIndex);
        var nextArrival = _frames
            .Concat(_sourceHoldFrames)
            .Where(frame => frame.Withdraw is null || frame.ArrivalIndex == arrivalIndex)
            .Select(static frame => frame.ArrivalIndex)
            .DefaultIfEmpty(long.MinValue)
            .Min();
        if (nextArrival != arrivalIndex || sourceIndex < 0 && holdIndex < 0)
            throw new InvalidOperationException(
                $"Actor '{actorId}' abort restore acknowledgement is out of order."
            );

        if (sourceIndex >= 0)
        {
            var frame = _frames[sourceIndex];
            _frames.RemoveAt(sourceIndex);
            ReleaseSourceReservation(_sourceIngressAdmission, frame);
        }
        else
        {
            var frame = _sourceHoldFrames[holdIndex];
            _sourceHoldFrames.RemoveAt(holdIndex);
            ReleaseSourceReservation(_sourceHoldAdmission, frame);
        }
    }

    private static void ReleaseSourceReservation(
        ZLinkBoundedIngressAdmission admission,
        ZLinkActorHandoffFrame frame
    )
    {
        // A transferred durable frame has no reservation in this source's ingress pool.
        if (frame.CanonicalEncodedLength != 0)
            admission.Release(frame.CanonicalEncodedLength);
    }

    internal void CompleteAbortCaptureRestore()
    {
        AwaitStateLane(_lane.RunAsync(CompleteAbortCaptureRestoreCore));
    }

    internal IReadOnlyList<ZLinkActorHandoffFrame> ExpireSourceCapture(
        ZLinkBackendActorRef sourceActor
    )
    {
        TaskCompletionSource? completion = null;
        var pending = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (IsSourceRetiredOnStateLane())
                    return Array.Empty<ZLinkActorHandoffFrame>();
                if (_sourcePhase is not (ZLinkActorSourceHandoffPhase.Capturing))
                    throw new InvalidOperationException(
                        $"Actor '{actorId}' does not have a source capture to expire."
                    );
                var frames = _frames
                    .Concat(_sourceHoldFrames)
                    .OrderBy(static frame => frame.ArrivalIndex)
                    .ToArray();
                _sourcePhase = ZLinkActorSourceHandoffPhase.Expired;
                _staleSourceActor = sourceActor;
                ReleaseSourceMembershipNotice();
                _sourceIngressAdmission.ReleaseAll();
                _sourceHoldAdmission.ReleaseAll();
                ClearFramesLocked(_frames);
                ClearFramesLocked(_sourceHoldFrames);
                ClearMessageFollowRouteLocked();
                completion = _sourceCompletion;
                _sourceCompletion = null;
                return frames;
            })
        );
        completion?.TrySetResult();
        return pending;
    }

    private void CompleteAbortCaptureRestoreCore()
    {
        TaskCompletionSource? completion;
        if (_sourcePhase != ZLinkActorSourceHandoffPhase.AbortRestoring)
            throw new InvalidOperationException(
                $"Actor '{actorId}' does not have an abort restore to complete."
            );
        if (_frames.Any(static frame => frame.Withdraw is null) || _sourceHoldFrames.Count != 0)
            throw new InvalidOperationException(
                $"Actor '{actorId}' abort restore still has queued frames."
            );
        _sourcePhase = ZLinkActorSourceHandoffPhase.Idle;
        ReleaseSourceMembershipNotice();
        _sourceIngressAdmission.ReleaseAll();
        _sourceHoldAdmission.ReleaseAll();
        ClearFramesLocked(_sourceHoldFrames);
        _importedFrameCount = 0;
        _sourceTrailingImported = false;
        _sourceCaptureSealed = false;
        _sourceCommittedFrameCount = -1;
        _sourceCommittedHoldCount = 0;

        _staleSourceActor = null;
        completion = _sourceCompletion;
        _sourceCompletion = null;
        ClearMessageFollowRouteLocked();
        completion?.TrySetResult();
    }

    public ZLinkActorFrameRouteResolution ResolveFrameRoute(
        ZLinkBackendActorRef? currentActor,
        ZLinkBackendActorRef frameActor
    )
    {
        var result = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var target = default(ZLinkBackendActorRef);
                var route = ResolveFrameRouteLocked(currentActor, frameActor, out target);
                return (route, target);
            })
        );
        return new ZLinkActorFrameRouteResolution(result.route, result.target);
    }

    public ZLinkActorFrameRoute ResolveFrameRoute(
        ZLinkBackendActorRef? currentActor,
        ZLinkBackendActorRef frameActor,
        out ZLinkBackendActorRef targetActor
    )
    {
        var result = ResolveFrameRoute(currentActor, frameActor);
        targetActor = result.TargetActor;
        return result.Route;
    }

    public ZLinkActorMessageFollowRouteResolution RouteFrame(
        ZLinkBackendActorRef? currentActor,
        ZLinkBackendActorRef frameActor
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() => ResolveMessageFollowRouteOnStateLane(currentActor, frameActor))
        );
    }

    private ZLinkActorMessageFollowRouteResolution ResolveMessageFollowRouteOnStateLane(
        ZLinkBackendActorRef? currentActor,
        ZLinkBackendActorRef frameActor
    )
    {
        var targetActor = default(ZLinkBackendActorRef);
        var route = ResolveFrameRouteLocked(currentActor, frameActor, out targetActor);
        var messageFollowRoute =
            route == ZLinkActorFrameRoute.MessageFollow ? _messageFollowRoute : null;
        return new ZLinkActorMessageFollowRouteResolution(route, messageFollowRoute);
    }

    public ZLinkActorFrameRoute RouteFrame(
        ZLinkBackendActorRef? currentActor,
        ZLinkBackendActorRef frameActor,
        out ZLinkActorMessageFollowRoute? messageFollowRoute
    )
    {
        var result = RouteFrame(currentActor, frameActor);
        messageFollowRoute = result.MessageFollowRoute;
        return result.Route;
    }

    public void Reset()
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                _sourcePhase = ZLinkActorSourceHandoffPhase.Idle;
                ReleaseSourceMembershipNotice();
                _targetPhase = ZLinkActorTargetHandoffPhase.Idle;
                _sourceIngressAdmission.ReleaseAll();
                _sourceHoldAdmission.ReleaseAll();
                ClearFramesLocked(_frames);
                ClearFramesLocked(_sourceHoldFrames);
                _importedFrameCount = 0;
                _sourceTrailingImported = false;
                _sourceCaptureSealed = false;
                _sourceCommittedFrameCount = -1;
                _sourceCommittedHoldCount = 0;
                _handoffId = null;
                _joinRequest = null;
                _preparation = null;
                ResetJoinedNotificationFlagsLocked();
                _targetCompletion?.TrySetException(
                    new InvalidOperationException($"Actor '{actorId}' target handoff was reset.")
                );
                _targetCompletion = null;
                _targetReplayCompletion?.TrySetException(
                    new InvalidOperationException($"Actor '{actorId}' target handoff was reset.")
                );
                _targetReplayCompletion = null;
                _deferredJoinAwaitingTarget = false;
                _canonicalMaintenanceDrain = null;
                _canonicalMaintenanceReplayReservations.Clear();
                _sourceCompletion?.TrySetResult();
                _sourceCompletion = null;
                _staleSourceActor = null;
                ClearMessageFollowRouteLocked();
            })
        );
    }

    public void AbortRuntimeGeneration(Exception failure)
    {
        ArgumentNullException.ThrowIfNull(failure);
        TaskCompletionSource<ZLinkRemoteActorJoinReply>? preparation;
        preparation = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                preparation = _preparation;
                _sourcePhase = ZLinkActorSourceHandoffPhase.Idle;
                ReleaseSourceMembershipNotice();
                _targetPhase = ZLinkActorTargetHandoffPhase.Idle;
                _sourceIngressAdmission.ReleaseAll();
                _sourceHoldAdmission.ReleaseAll();
                ClearFramesLocked(_frames);
                ClearFramesLocked(_sourceHoldFrames);
                _importedFrameCount = 0;
                _sourceTrailingImported = false;
                _sourceCaptureSealed = false;
                _sourceCommittedFrameCount = -1;
                _sourceCommittedHoldCount = 0;
                _handoffId = null;
                _joinRequest = null;
                _preparation = null;
                ResetJoinedNotificationFlagsLocked();
                _targetCompletion?.TrySetException(failure);
                _targetCompletion = null;
                _targetReplayCompletion?.TrySetException(failure);
                _targetReplayCompletion = null;
                _deferredJoinAwaitingTarget = false;
                _canonicalMaintenanceDrain = null;
                _canonicalMaintenanceReplayReservations.Clear();
                _sourceCompletion?.TrySetException(failure);
                _sourceCompletion = null;
                _staleSourceActor = null;
                ClearMessageFollowRouteLocked();
                return preparation;
            })
        );

        preparation?.TrySetException(failure);
    }

    private ZLinkActorFrameRoute ResolveFrameRouteLocked(
        ZLinkBackendActorRef? currentActor,
        ZLinkBackendActorRef frameActor,
        out ZLinkBackendActorRef targetActor
    )
    {
        targetActor = currentActor ?? frameActor;
        if (
            _targetPhase
            is ZLinkActorTargetHandoffPhase.Failed
                or ZLinkActorTargetHandoffPhase.Quarantined
        )
            return ZLinkActorFrameRoute.Stale;
        if (_messageFollowRoute is { } messageFollowRoute)
        {
            if (!messageFollowRoute.Lease.IsActive)
            {
                //  Spec 30 §11: S4 route removal and the retransmission
                //  window are independent source-local deadlines. The
                //  lease going inactive only means S4 (the route is no
                //  longer usable for follow-routing) — it does not mean
                //  the retransmission window has also elapsed. Stop
                //  routing through it here, but leave the SafeToShutdown
                //  obligation to RemoveMessageFollowRouteAfterDelayAsync,
                //  which releases it only after both deadlines pass.
                _messageFollowRoute = null;
                messageFollowRoute.Lease.Cancel();
            }
            else if (
                messageFollowRoute.SourceActor.NodeRid == frameActor.NodeRid
                && messageFollowRoute.SourceActor.Generation == frameActor.Generation
            )
            {
                targetActor = messageFollowRoute.TargetActor;
                return ZLinkActorFrameRoute.MessageFollow;
            }
        }

        if (
            _staleSourceActor is { } stale
            && stale.NodeRid == frameActor.NodeRid
            && stale.Generation == frameActor.Generation
        )
            return _sourcePhase == ZLinkActorSourceHandoffPhase.MessageFollowCommitted
                ? ZLinkActorFrameRoute.MessageFollowExpired
                : ZLinkActorFrameRoute.Stale;

        if (
            targetActor.NodeRid == frameActor.NodeRid
            && targetActor.Generation == frameActor.Generation
        )
            return ZLinkActorFrameRoute.Current;

        return ZLinkActorFrameRoute.Stale;
    }

    private async Task RemoveMessageFollowRouteAfterDelayAsync(
        TimeSpan duration,
        TimeSpan retransmissionWindow,
        long committedAt,
        CancellationTokenSource expiry
    )
    {
        try
        {
            var committedElapsed = timeProvider.GetElapsedTime(0, committedAt);
            //  S4 (spec 25 §5/30 §11): the Message Follow route becomes
            //  removable this long after S1. route_convergence (S1→S4) is
            //  recorded as its own event right here — it must not wait for
            //  the retransmission-window tail below, or a deployment that
            //  configures a longer window than follow duration would
            //  inflate the metric past S4.
            await ZLinkDeadlineDelay
                .WaitAsync(committedElapsed + duration, timeProvider, expiry.Token)
                .ConfigureAwait(false);
            ZLinkRuntimeMetrics.RecordRelocationRouteConvergence(
                timeProvider.GetElapsedTime(committedAt),
                "actor"
            );
            //  SafeToShutdown additionally requires the cutover
            //  retransmission window to have ended (spec 30 §11). Both
            //  waits share the same S1 clock, so this only adds the
            //  remainder when the window outlives the follow duration.
            var retransmissionDeadline = committedElapsed + retransmissionWindow;
            if (retransmissionDeadline > committedElapsed + duration)
                await ZLinkDeadlineDelay
                    .WaitAsync(retransmissionDeadline, timeProvider, expiry.Token)
                    .ConfigureAwait(false);
            await _lane
                .RunAsync(() =>
                {
                    if (!ReferenceEquals(_messageFollowExpiry, expiry))
                        return;

                    ClearMessageFollowRouteLocked();
                    diagnostic?.Invoke("message_follow_route_removed entries=0");
                })
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (expiry.IsCancellationRequested)
        {
            //  Shutdown called before S4 published (spec 30 §11 allows
            //  this): the caller that canceled `expiry` already released
            //  the SafeToShutdown obligation via ClearMessageFollowRouteLocked.
            //  The measurement window never elapsed, so no metric sample.
        }
        finally
        {
            expiry.Dispose();
        }
    }

    private void ClearMessageFollowRouteLocked()
    {
        _messageFollowRoute?.Lease.Cancel();
        _messageFollowRoute = null;
        var expiry = _messageFollowExpiry;
        _messageFollowExpiry = null;
        expiry?.Cancel();
        //  Spec 30 §11: this is the single point every source exit path —
        //  normal S4+window completion, abort, and reset — funnels
        //  through, so the SafeToShutdown obligation acquired at seal
        //  (BeginPendingRelocationUnit) always releases exactly once, no
        //  matter how the unit ends. The setter disposes the token it
        //  replaces.
        SetPendingShutdownToken(null);
    }
}

internal readonly record struct ZLinkActorMessageFollowRoute(
    ZLinkBackendActorRef SourceActor,
    ZLinkBackendActorRef TargetActor,
    string TargetMeshName,
    ulong SourceNodeGeneration,
    ulong TargetNodeGeneration,
    ulong SourceAuthorityOwnerGeneration,
    ulong TargetAuthorityOwnerGeneration,
    ulong SourceOwnerLeaseGeneration,
    ulong TargetOwnerLeaseGeneration,
    ZLinkActorMessageFollowLease Lease
);

internal readonly record struct ZLinkActorHandoffImportResult(
    bool OwnsImport,
    Task<ZLinkRemoteActorJoinReply> Preparation
);

internal readonly record struct ZLinkActorFrameRouteResolution(
    ZLinkActorFrameRoute Route,
    ZLinkBackendActorRef TargetActor
);

internal readonly record struct ZLinkActorMessageFollowRouteResolution(
    ZLinkActorFrameRoute Route,
    ZLinkActorMessageFollowRoute? MessageFollowRoute
);

internal readonly record struct ZLinkActorHandoffIngressStateSnapshot(
    ZLinkActorHandoffCaptureResult Capture,
    bool BlocksLocalDispatch,
    ZLinkActorMessageFollowRouteResolution Route
);

internal sealed class ZLinkActorMessageFollowLease(TimeProvider timeProvider, TimeSpan duration)
{
    private readonly ZLinkStateLane _lane = new();
    private readonly ZLinkMessageFollowSuppressionRegistry _suppression = new(capacity: 1);
    private ZLinkActorMessageFollowLeasePhase _phase = ZLinkActorMessageFollowLeasePhase.Committed;
    private readonly long _committedAt = timeProvider.GetTimestamp();

    public bool IsActive => AwaitStateLane(_lane.RunAsync(IsActiveCore));

    internal long CommittedAt => _committedAt;

    public void Cancel()
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                _phase = ZLinkActorMessageFollowLeasePhase.Cancelled;
                _suppression.ExpireAll();
            })
        );
    }

    internal bool TryBeginMessageFollowNotice(ZLinkMessageFollowFence fence)
    {
        return AwaitStateLane(_lane.RunAsync(() => IsActiveCore() && _suppression.TryBegin(fence)));
    }

    internal void MarkMessageFollowNoticeSent(ZLinkMessageFollowFence fence) =>
        _suppression.MarkSent(fence);

    internal void AbortMessageFollowNotice(ZLinkMessageFollowFence fence) =>
        _suppression.Abort(fence);

    private bool IsActiveCore() =>
        _phase == ZLinkActorMessageFollowLeasePhase.Committed
        && timeProvider.GetElapsedTime(_committedAt) < duration;
}

internal enum ZLinkActorMessageFollowLeasePhase
{
    Committed,
    Cancelled,
}

internal enum ZLinkActorSourceHandoffPhase
{
    Idle,
    Capturing,
    AbortRestoring,
    MessageFollowCommitted,
    Migrated,
    Expired,
}

internal enum ZLinkActorTargetHandoffPhase
{
    Idle,
    Importing,
    AuthorityCommitted,
    NotifyingJoined,
    Prepared,
    Replaying,
    AdmissionOpenDraining,
    Failed,
    Completed,
    Quarantined,
    RolledBack,
}
