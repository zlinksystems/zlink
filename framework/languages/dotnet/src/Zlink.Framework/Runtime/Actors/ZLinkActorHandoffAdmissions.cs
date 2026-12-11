using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.Runtime.Actors;

internal readonly record struct ZLinkActorHandoffDrainSnapshot(long Epoch, bool IsSafe);

internal sealed class ZLinkActorHandoffAdmissions(
    TimeProvider? timeProvider = null,
    Action<string>? diagnostic = null,
    TimeSpan preparationTimeout = default
)
{
    private readonly ZLinkStateLane _lane = new();
    private readonly Dictionary<string, PendingAdmission> _pending = new(StringComparer.Ordinal);
    private readonly Dictionary<string, AdmissionExecution> _admitting = new(
        StringComparer.Ordinal
    );
    private readonly Dictionary<string, TerminalOutcome> _terminal = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;
    private CancellationTokenSource _generationStop = new();
    private TaskCompletionSource _drainSafe = CompletedSignal();
    private bool _drainUnsafe;
    private long _drainEpoch;

    internal ValueTask<ZLinkActorHandoffDrainSnapshot> SnapshotDrainAsync() =>
        _lane.RunAsync(() => new ZLinkActorHandoffDrainSnapshot(_drainEpoch, IsDrainSafeLocked()));

    public async Task WaitUntilDrainSafeAsync(CancellationToken cancellationToken)
    {
        var wait = await _lane.RunAsync(() => _drainSafe.Task).ConfigureAwait(false);
        await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<ZLinkRemoteActorAdmissionReply> AdmitAsync(
        ZLinkRemoteActorAdmissionRequest request,
        string targetSpotId,
        Func<CancellationToken, ValueTask<ZLinkRemoteActorAdmissionReply>> admit,
        CancellationToken cancellationToken,
        Func<bool>? targetDiscarded = null,
        Func<TimeSpan, CancellationToken, ValueTask>? prepareAccepted = null
    )
    {
        ArgumentNullException.ThrowIfNull(admit);
        var start = await RunPreparationTurnAsync(now =>
            {
                AdmissionExecution execution;
                if (_pending.TryGetValue(request.HandoffId, out var pending))
                {
                    if (pending.IsPreparationExpired(now))
                    {
                        RemovePendingLocked(request.HandoffId, pending);
                    }
                    else
                    {
                        if (!pending.Matches(request, targetSpotId))
                            throw new InvalidOperationException(
                                $"Handoff admission '{request.HandoffId}' was retried with different request data."
                            );
                        return new AdmissionStart(null, false, pending.Reply);
                    }
                }

                if (_admitting.TryGetValue(request.HandoffId, out execution!))
                {
                    if (!execution.Matches(request, targetSpotId))
                        throw new InvalidOperationException(
                            $"Handoff admission '{request.HandoffId}' is already assigned to another request."
                        );
                }
                else
                {
                    execution = new AdmissionExecution(request, targetSpotId);
                    _admitting.Add(request.HandoffId, execution);
                    MarkDrainUnsafeLocked();
                    return new AdmissionStart(execution, true, null);
                }
                return new AdmissionStart(execution, false, null);
            })
            .ConfigureAwait(false);

        if (start.Reply is not null)
            return start.Reply;

        var execution = start.Execution!;
        if (!start.OwnsExecution)
            return await execution.Task.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            EnsureDeadlineAndCancellation(request, cancellationToken);
            var reply = await admit(cancellationToken).ConfigureAwait(false);
            await RegisterReservedAsync(
                    request,
                    targetSpotId,
                    reply,
                    targetDiscarded,
                    prepareAccepted,
                    cancellationToken
                )
                .ConfigureAwait(false);
            execution.Complete(reply);
            return reply;
        }
        catch (Exception exception)
        {
            execution.Fail(exception);
            throw;
        }
        finally
        {
            await _lane
                .RunAsync(() =>
                {
                    if (
                        _admitting.TryGetValue(request.HandoffId, out var current)
                        && ReferenceEquals(current, execution)
                    )
                        _admitting.Remove(request.HandoffId);
                    TryCompleteDrainSafeLocked();
                })
                .ConfigureAwait(false);
        }
    }

    public ValueTask<ZLinkRemoteActorAdmissionReply?> TryGetReplyAsync(
        ZLinkRemoteActorAdmissionRequest request,
        string targetSpotId
    ) =>
        RunPreparationTurnAsync<ZLinkRemoteActorAdmissionReply?>(now =>
        {
            if (_pending.TryGetValue(request.HandoffId, out var pending))
            {
                if (pending.IsPreparationExpired(now))
                {
                    RemovePendingLocked(request.HandoffId, pending);
                    return null;
                }
                else if (pending.Matches(request, targetSpotId))
                {
                    return pending.Reply;
                }
            }

            return null;
        });

    public ValueTask RegisterAsync(
        ZLinkRemoteActorAdmissionRequest request,
        string targetSpotId,
        ZLinkRemoteActorAdmissionReply reply
    ) => RegisterReservedAsync(request, targetSpotId, reply);

    private async ValueTask RegisterReservedAsync(
        ZLinkRemoteActorAdmissionRequest request,
        string targetSpotId,
        ZLinkRemoteActorAdmissionReply reply,
        Func<bool>? targetDiscarded = null,
        Func<TimeSpan, CancellationToken, ValueTask>? prepareAccepted = null,
        CancellationToken cancellationToken = default
    )
    {
        if (string.IsNullOrWhiteSpace(request.HandoffId))
            throw new InvalidOperationException("Remote actor admission requires a handoff id.");

        // Command 28 has no request deadline. Its lifetime starts when the target
        // accepts, and the temporary queue and reservation use that same deadline.
        var lifetime = request.Canonical is not null
            ? preparationTimeout
            : DateTimeOffset.FromUnixTimeMilliseconds(request.DeadlineUnixTimeMilliseconds)
                - _timeProvider.GetUtcNow();
        var deadline = _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp()) + lifetime;
        if (reply.Accepted && prepareAccepted is not null)
            await prepareAccepted(deadline, cancellationToken).ConfigureAwait(false);

        var pending = new PendingAdmission(request, targetSpotId, deadline, reply);
        var added = await RunPreparationTurnAsync(now =>
            {
                if (deadline <= ReadPreparationClock(_timeProvider))
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DeadlineExceeded,
                        $"Actor '{request.ActorId}' handoff admission deadline has expired."
                    );
                if (targetDiscarded?.Invoke() == true)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.NotFound,
                        $"Spot '{targetSpotId}' was discarded before membership admission settled."
                    );
                if (_pending.TryGetValue(request.HandoffId, out var existing))
                {
                    if (existing.IsPreparationExpired(now))
                    {
                        RemovePendingLocked(request.HandoffId, existing);
                    }
                    else
                    {
                        if (!existing.Matches(request, targetSpotId))
                            throw new InvalidOperationException(
                                $"Handoff admission '{request.HandoffId}' is already assigned to another actor."
                            );
                        return false;
                    }
                }

                _pending.Add(request.HandoffId, pending);
                if (reply.Accepted)
                    MarkDrainUnsafeLocked();
                return true;
            })
            .ConfigureAwait(false);

        if (!added)
            return;

        var generationToken = await _lane
            .RunAsync(() => _generationStop.Token)
            .ConfigureAwait(false);
        using (ExecutionContext.SuppressFlow())
        {
            pending.SetExpirationTask(ExpireAsync(request.HandoffId, pending, generationToken));
        }
    }

    private void EnsureDeadlineAndCancellation(
        ZLinkRemoteActorAdmissionRequest request,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (
            request.Canonical is null
            && DateTimeOffset.FromUnixTimeMilliseconds(request.DeadlineUnixTimeMilliseconds)
                <= _timeProvider.GetUtcNow()
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                $"Actor '{request.ActorId}' handoff admission deadline has expired."
            );
    }

    internal ValueTask<string[]> DiscardUnclaimedForShutdownAsync() =>
        _lane.RunAsync(() =>
        {
            var discarded = _pending
                .Values.Where(pending => pending.Reply.Accepted && pending.Committing is null)
                .ToArray();
            foreach (var pending in discarded)
            {
                RemovePendingLocked(pending.HandoffId, pending);
            }
            return discarded.Select(pending => pending.HandoffId).ToArray();
        });

    internal ValueTask DiscardLocationSpotAsync(string spotId) =>
        _lane.RunAsync(() =>
        {
            foreach (
                var pending in _pending
                    .Values.Where(item => item.TargetSpotId == spotId && item.Committing is null)
                    .ToArray()
            )
                _pending.Remove(pending.HandoffId);
            TryCompleteDrainSafeLocked();
        });

    internal ValueTask<Func<ValueTask>?> ReceiveRestoreAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        Action<string> releasePrewarm,
        Func<TimeProvider, TimeSpan> captureArrival
    ) =>
        RunPreparationTurnAsync(
            arrival => ClaimRestore(prepare, releasePrewarm, arrival),
            captureArrival
        );

    private Func<ValueTask>? ClaimRestore(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        Action<string> releasePrewarm,
        TimeSpan arrival
    )
    {
        var handoffId = HandoffId(prepare);
        if (!_pending.TryGetValue(handoffId, out var pending) || !pending.IsCanonical)
            return null;

        pending.ValidatePrepare(prepare);
        if (pending.Committing is { } attempt)
        {
            if (attempt != prepare.TargetAttemptGeneration)
                throw RestoreUnavailable(handoffId);
            return null;
        }

        if (pending.IsPreparationExpired(arrival) || !pending.Reply.Accepted)
            throw RestoreUnavailable(handoffId);
        if (prepare.DeadlineUnixMs <= (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                "Actor Restore arrived after the source deadline."
            );

        pending.Committing = prepare.TargetAttemptGeneration;
        return () =>
            _lane.RunAsync(() =>
            {
                if (RemovePendingLocked(handoffId, pending))
                    releasePrewarm(handoffId);
            });
    }

    internal ValueTask<bool> ReleaseExpiredPrewarmAsync(
        string handoffId,
        TimeSpan deadline,
        Action<string> releasePrewarm
    ) =>
        RunPreparationTurnAsync(_ =>
        {
            if (
                !_pending.TryGetValue(handoffId, out var pending)
                || pending.Deadline == deadline
                    && (!pending.IsCanonical || TryExpirePreparationLocked(handoffId, pending))
            )
            {
                releasePrewarm(handoffId);
                return true;
            }
            return false;
        });

    internal ValueTask ValidateRestoreAsync(
        ZLinkRemoteActorJoinRequest request,
        string targetSpotId,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                !string.Equals(request.HandoffId, HandoffId(prepare), StringComparison.Ordinal)
                || !_pending.TryGetValue(request.HandoffId, out var pending)
                || !pending.Matches(request, targetSpotId)
            )
                throw RestoreUnavailable(request.HandoffId);

            if (!pending.IsCanonical)
            {
                // Router-channel admission already uses the source deadline.
                BeginCommitLocked(request, targetSpotId, pending, restore: true);
                return;
            }

            if (pending.Committing != prepare.TargetAttemptGeneration)
                throw RestoreUnavailable(request.HandoffId);
            pending.ValidateCommit(request, targetSpotId);
        });

    private static string HandoffId(ZLinkServiceWireCodec.RelocationPrepareRecord prepare) =>
        $"{prepare.RelocationId.High:x16}{prepare.RelocationId.Low:x16}";

    private static ZLinkFrameworkException RestoreUnavailable(string handoffId) =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Actor handoff admission '{handoffId}' has no preparation for this Restore."
        );

    public ValueTask BeginCommitAsync(ZLinkRemoteActorJoinRequest request, string targetSpotId) =>
        _lane.RunAsync(() =>
        {
            if (
                !_pending.TryGetValue(request.HandoffId, out var pending)
                || !pending.Matches(request, targetSpotId)
            )
            {
                var missing =
                    $"Actor '{request.ActorId}' does not have a matching pending handoff admission '{request.HandoffId}'.";
                throw new InvalidOperationException(missing);
            }
            BeginCommitLocked(request, targetSpotId, pending, restore: false);
        });

    private void BeginCommitLocked(
        ZLinkRemoteActorJoinRequest request,
        string targetSpotId,
        PendingAdmission pending,
        bool restore
    )
    {
        if (pending.Deadline <= _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp()))
        {
            RemovePendingLocked(request.HandoffId, pending);
            if (restore)
                throw RestoreUnavailable(request.HandoffId);
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                $"Actor '{request.ActorId}' handoff admission '{request.HandoffId}' has expired."
            );
        }

        if (!pending.Reply.Accepted)
            throw new InvalidOperationException(
                $"Actor '{request.ActorId}' handoff admission '{request.HandoffId}' was rejected."
            );

        pending.ValidateCommit(request, targetSpotId);
        pending.Committing = request.TargetAttemptGeneration;
    }

    public ValueTask RollbackCommitAsync(
        ZLinkRemoteActorJoinRequest request,
        string targetSpotId
    ) =>
        _lane.RunAsync(() =>
        {
            if (!_pending.TryGetValue(request.HandoffId, out var pending))
                return;
            pending.ValidateCommit(request, targetSpotId);
            if (
                pending.IsCanonical
                || pending.Deadline <= _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp())
            )
            {
                RemovePendingLocked(request.HandoffId, pending);
                return;
            }
            pending.Committing = null;
        });

    public ValueTask CompleteAsync(string handoffId) =>
        _lane.RunAsync(() =>
        {
            _pending.Remove(handoffId);
            TryCompleteDrainSafeLocked();
        });

    public ValueTask AbortAsync(string handoffId, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync(() =>
        {
            _pending.Remove(handoffId);
            TryCompleteDrainSafeLocked();
        });
    }

    public ValueTask AbortReservationAsync(
        ZLinkRemoteActorAdmissionAbortRequest request,
        string targetSpotId,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync(() =>
        {
            if (!_pending.TryGetValue(request.HandoffId, out var pending))
                return;
            if (!pending.MatchesAbort(request, targetSpotId))
                throw new InvalidOperationException(
                    $"Actor '{request.ActorId}' admission abort does not match reservation '{request.HandoffId}'."
                );
            _pending.Remove(request.HandoffId);
            TryCompleteDrainSafeLocked();
        });
    }

    public ValueTask<ZLinkRemoteActorJoinReply?> TryGetJoinOutcomeAsync(
        ZLinkRemoteActorJoinRequest request,
        string targetSpotId
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                _terminal.TryGetValue(request.HandoffId, out var terminal)
                && terminal.Matches(request, targetSpotId)
            )
            {
                return terminal.Reply;
            }

            return null;
        });

    public ValueTask RecordJoinOutcomeAsync(
        ZLinkRemoteActorJoinRequest request,
        string targetSpotId,
        ZLinkRemoteActorJoinReply reply,
        TimeSpan? preparedCompletionTimeout = null
    ) =>
        _lane.RunAsync(() =>
        {
            if (_terminal.TryGetValue(request.HandoffId, out var existing))
            {
                if (!existing.Matches(request, targetSpotId))
                    throw new InvalidOperationException(
                        $"Handoff outcome '{request.HandoffId}' is already assigned to another transaction."
                    );
                return;
            }

            _terminal.Add(
                request.HandoffId,
                new TerminalOutcome(
                    request,
                    targetSpotId,
                    reply,
                    reply.Accepted && preparedCompletionTimeout is { } timeout
                        ? _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp()) + timeout
                        : null
                )
            );
        });

    public ValueTask RejectPreparedJoinOutcomeAsync(
        ZLinkRemoteActorJoinRequest request,
        string targetSpotId,
        ZLinkRemoteActorJoinReply rejectedReply
    )
    {
        if (rejectedReply.Accepted)
            throw new ArgumentException(
                "A compensated handoff outcome must be rejected.",
                nameof(rejectedReply)
            );

        return _lane.RunAsync(() =>
        {
            if (!_terminal.TryGetValue(request.HandoffId, out var terminal))
            {
                _terminal.Add(
                    request.HandoffId,
                    new TerminalOutcome(request, targetSpotId, rejectedReply, null)
                );
                return;
            }

            if (!terminal.Matches(request, targetSpotId))
                throw new InvalidOperationException(
                    $"Handoff outcome '{request.HandoffId}' is already assigned to another transaction."
                );
            if (terminal.Phase != ZLinkActorCommitPhase.Prepared)
                return;

            terminal.Reply = rejectedReply;
            terminal.Phase = ZLinkActorCommitPhase.Rejected;
        });
    }

    public ValueTask<bool> TryBeginCompletionAsync(
        ZLinkRemoteActorHandoffCompletionRequest request,
        string targetSpotId
    ) =>
        _lane.RunAsync(() =>
        {
            var terminal = ValidateCompletionLocked(request, targetSpotId);
            switch (terminal.Phase)
            {
                case ZLinkActorCommitPhase.Prepared:
                    if (terminal.Completion is null)
                        terminal.Completion = request;
                    else if (!terminal.Matches(request, targetSpotId))
                        throw new InvalidOperationException(
                            $"Actor '{request.ActorId}' handoff completion '{request.HandoffId}' was retried with different frame data."
                        );
                    terminal.Phase = ZLinkActorCommitPhase.Completing;
                    return true;
                case ZLinkActorCommitPhase.Completed:
                    if (!terminal.Matches(request, targetSpotId))
                        throw new InvalidOperationException(
                            $"Actor '{request.ActorId}' handoff completion '{request.HandoffId}' was retried with different frame data."
                        );
                    return false;
                case ZLinkActorCommitPhase.Completing:
                    throw new InvalidOperationException(
                        $"Actor '{request.ActorId}' handoff completion is already in progress."
                    );
                default:
                    throw new ZLinkActorHandoffRejectedException(
                        $"Actor '{request.ActorId}' handoff completion is no longer accepted."
                    );
            }
        });

    public ValueTask CancelCompletionAsync(
        ZLinkRemoteActorHandoffCompletionRequest request,
        string targetSpotId
    ) =>
        _lane.RunAsync(() =>
        {
            var terminal = ValidateCompletionLocked(request, targetSpotId);
            if (terminal.Phase == ZLinkActorCommitPhase.Completing)
                terminal.Phase = ZLinkActorCommitPhase.Prepared;
        });

    public ValueTask<bool> TryExpirePreparedCommitAsync(
        ZLinkRemoteActorJoinRequest request,
        string targetSpotId,
        ZLinkRemoteActorJoinReply rejectedReply
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                !_terminal.TryGetValue(request.HandoffId, out var terminal)
                || !terminal.Matches(request, targetSpotId)
                || terminal.Phase != ZLinkActorCommitPhase.Prepared
                || terminal.PreparedCompletionDeadline is not { } deadline
                || deadline > _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp())
            )
                return false;

            terminal.Reply = rejectedReply;
            terminal.Phase = ZLinkActorCommitPhase.Expired;
            return true;
        });

    public ValueTask<bool> IsPreparedCommitPendingAsync(
        ZLinkRemoteActorJoinRequest request,
        string targetSpotId
    ) =>
        _lane.RunAsync(() =>
        {
            return _terminal.TryGetValue(request.HandoffId, out var terminal)
                && terminal.Matches(request, targetSpotId)
                && terminal.Reply.Accepted
                && terminal.Phase
                    is ZLinkActorCommitPhase.Prepared
                        or ZLinkActorCommitPhase.Completing;
        });

    public async Task WaitForTerminalCompletionAsync(
        ZLinkRemoteActorJoinRequest request,
        string targetSpotId,
        CancellationToken cancellationToken
    )
    {
        var completion = await _lane
            .RunAsync(() =>
            {
                if (
                    !_terminal.TryGetValue(request.HandoffId, out var terminal)
                    || !terminal.Matches(request, targetSpotId)
                )
                    throw new InvalidOperationException(
                        $"Actor '{request.ActorId}' does not have a matching terminal handoff."
                    );
                return terminal.TerminalCompletion;
            })
            .ConfigureAwait(false);
        await completion.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    public ValueTask RecordCompletionAsync(
        ZLinkRemoteActorHandoffCompletionRequest request,
        string targetSpotId
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                !_terminal.TryGetValue(request.HandoffId, out var terminal)
                || !string.Equals(
                    terminal.Request.ActorId,
                    request.ActorId,
                    StringComparison.Ordinal
                )
            )
                throw new InvalidOperationException(
                    $"Actor '{request.ActorId}' does not have a terminal handoff '{request.HandoffId}'."
                );
            if (
                !terminal.Matches(request, targetSpotId, requireRecordedCompletion: false)
                || terminal.Completion is not null && !terminal.Matches(request, targetSpotId)
            )
                throw new InvalidOperationException(
                    $"Actor '{request.ActorId}' handoff completion '{request.HandoffId}' conflicts with its terminal result."
                );
            if (terminal.Phase != ZLinkActorCommitPhase.Completing)
                throw new InvalidOperationException(
                    $"Actor '{request.ActorId}' handoff completion is not active."
                );
            terminal.Phase = ZLinkActorCommitPhase.Completed;
            terminal.CompleteTerminal();
        });

    private TerminalOutcome ValidateCompletionLocked(
        ZLinkRemoteActorHandoffCompletionRequest request,
        string targetSpotId
    )
    {
        if (
            !_terminal.TryGetValue(request.HandoffId, out var terminal)
            || !terminal.Reply.Accepted
            || !terminal.Matches(request, targetSpotId, requireRecordedCompletion: false)
        )
            // Terminal for the source's completion reconciliation: this
            // target no longer honors the handoff (expired or replaced), so
            // retrying the completion can never succeed.
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                $"Actor '{request.ActorId}' does not have a matching accepted handoff '{request.HandoffId}'."
            );
        return terminal;
    }

    public async ValueTask ResetGenerationAsync(CancellationToken cancellationToken = default)
    {
        var reset = await _lane
            .RunAsync(() =>
            {
                var stopped = _generationStop;
                _generationStop = new CancellationTokenSource();
                var admitting = _admitting.Values.ToArray();
                _admitting.Clear();
                var pending = _pending.Values.ToArray();
                _terminal.Clear();
                return new GenerationReset(stopped, admitting, pending);
            })
            .ConfigureAwait(false);

        reset.Stopped.Cancel();
        reset.Stopped.Dispose();
        foreach (var admission in reset.Pending)
        {
            try
            {
                await admission
                    .WaitForExpirationOwnerAsync()
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Generation cancellation hands cleanup to this shutdown path.
            }
        }
        foreach (var admission in reset.Pending)
        {
            await _lane
                .RunAsync(() =>
                {
                    if (
                        _pending.TryGetValue(admission.HandoffId, out var current)
                        && ReferenceEquals(current, admission)
                    )
                        _pending.Remove(admission.HandoffId);
                })
                .ConfigureAwait(false);
        }
        await _lane.RunAsync(TryCompleteDrainSafeLocked).ConfigureAwait(false);
        var failure = new InvalidOperationException(
            "Actor handoff admission belongs to a stopped framework runtime generation."
        );
        foreach (var execution in reset.Admitting)
            execution.Fail(failure);
    }

    // Receipt and every expiration producer submit through the same FIFO boundary.
    // A queued lookup must use its submission time so it cannot expire a later receipt.
    private ValueTask<T> RunPreparationTurnAsync<T>(
        Func<TimeSpan, T> work,
        Func<TimeProvider, TimeSpan>? captureTime = null
    ) =>
        _lane.EnqueueOrderedAsync(() => (captureTime ?? ReadPreparationClock)(_timeProvider), work);

    private static TimeSpan ReadPreparationClock(TimeProvider clock) =>
        clock.GetElapsedTime(0, clock.GetTimestamp());

    private async Task ExpireAsync(
        string handoffId,
        PendingAdmission pending,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await ZLinkDeadlineDelay
                .WaitAsync(pending.Deadline, _timeProvider, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        var expired = await RunPreparationTurnAsync(_ =>
                TryExpirePreparationLocked(handoffId, pending)
            )
            .ConfigureAwait(false);
        if (expired)
        {
            diagnostic?.Invoke(
                $"pending_admission_expired actor={pending.ActorId} handoff_id={handoffId}"
            );
        }
    }

    private void MarkDrainUnsafeLocked()
    {
        _drainUnsafe = true;
        _drainEpoch++;
        if (_drainSafe.Task.IsCompleted)
            _drainSafe = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
    }

    private bool IsDrainSafeLocked()
    {
        if (_admitting.Count != 0)
            return false;
        // Completed rejection replies remain replayable without owning handoff work.
        foreach (var pending in _pending.Values)
            if (pending.Reply.Accepted)
                return false;
        return true;
    }

    private void TryCompleteDrainSafeLocked()
    {
        if (_drainUnsafe && IsDrainSafeLocked())
        {
            _drainUnsafe = false;
            _drainEpoch++;
            _drainSafe.TrySetResult();
        }
    }

    private bool TryExpirePreparationLocked(string handoffId, PendingAdmission pending) =>
        pending.Committing is null && RemovePendingLocked(handoffId, pending);

    private bool RemovePendingLocked(string handoffId, PendingAdmission pending)
    {
        if (
            _pending.TryGetValue(handoffId, out var current)
            && ReferenceEquals(current, pending)
            && _pending.Remove(handoffId)
        )
        {
            TryCompleteDrainSafeLocked();
            return true;
        }
        return false;
    }

    private static TaskCompletionSource CompletedSignal()
    {
        var signal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        signal.SetResult();
        return signal;
    }

    private readonly record struct AdmissionStart(
        AdmissionExecution? Execution,
        bool OwnsExecution,
        ZLinkRemoteActorAdmissionReply? Reply
    );

    private readonly record struct GenerationReset(
        CancellationTokenSource Stopped,
        AdmissionExecution[] Admitting,
        PendingAdmission[] Pending
    );

    private sealed class PendingAdmission(
        ZLinkRemoteActorAdmissionRequest request,
        string targetSpotId,
        TimeSpan deadline,
        ZLinkRemoteActorAdmissionReply reply
    )
    {
        public string ActorId { get; } = request.ActorId;
        public string HandoffId { get; } = request.HandoffId;

        public TimeSpan Deadline { get; } = deadline;

        public ZLinkRemoteActorAdmissionReply Reply { get; } = reply;

        // A canonical claim carries the wire target attempt that owns the preparation.
        public ulong? Committing { get; set; }

        public bool IsCanonical => request.Canonical is not null;

        public bool IsPreparationExpired(TimeSpan now) =>
            (!IsCanonical || Committing is null) && Deadline <= now;

        public void ValidatePrepare(ZLinkServiceWireCodec.RelocationPrepareRecord prepare)
        {
            var admission = request.Canonical!.Request;
            if (
                prepare.Object.ObjectId != request.ActorId
                || prepare.Object.ObjectGeneration != request.ActorGeneration
                || prepare.Object.ExpectedAuthorityOwnerGeneration
                    != request.ActorAuthorityOwnerGeneration
                || prepare.SourceNodeRid != admission.Actor.NodeRid
                || prepare.SourceNodeGeneration != admission.ActorNodeGeneration
                || prepare.Coordinator.LeaseGeneration != admission.ActorOwnerLeaseGeneration
                || prepare.Target.NodeRid != admission.TargetNodeRid
                || prepare.Target.NodeGeneration != admission.TargetNodeGeneration
                || prepare.Target.OwnerLeaseGeneration != admission.TargetOwnerLeaseGeneration
            )
                throw RestoreUnavailable(HandoffId);
        }

        public void ValidateCommit(
            ZLinkRemoteActorJoinRequest candidate,
            string candidateTargetSpotId
        )
        {
            if (
                !Matches(candidate, candidateTargetSpotId)
                || request.ActorGeneration != candidate.ActorGeneration
                || request.ActorAuthorityOwnerGeneration != candidate.ActorAuthorityOwnerGeneration
                || request.PredictedPayloadBytes != candidate.ReservedPayloadBytes
                || string.IsNullOrEmpty(Reply.ReservationToken)
                || !string.Equals(
                    Reply.ReservationToken,
                    candidate.ReservationToken,
                    StringComparison.Ordinal
                )
                || Reply.ReservedPayloadBytes != candidate.ReservedPayloadBytes
                || Reply.TargetNodeGeneration != candidate.TargetNodeGeneration
                || Reply.TargetSpotGeneration != candidate.TargetSpotGeneration
                || Reply.TargetAuthorityOwnerGeneration != candidate.TargetAuthorityOwnerGeneration
                || Reply.TargetSpotAuthorityOwnerGeneration
                    != candidate.TargetSpotAuthorityOwnerGeneration
                || Reply.TargetNodeRid is null
                || candidate.TargetNodeRid is null
                || !Reply.TargetNodeRid.AsSpan().SequenceEqual(candidate.TargetNodeRid)
            )
                throw new InvalidOperationException(
                    $"Actor '{candidate.ActorId}' handoff commit does not match its target reservation."
                );
        }

        private Task _expirationTask = Task.CompletedTask;

        public void SetExpirationTask(Task expirationTask) => _expirationTask = expirationTask;

        public Task WaitForExpirationOwnerAsync() => _expirationTask;

        internal string TargetSpotId => targetSpotId;

        public bool MatchesAbort(
            ZLinkRemoteActorAdmissionAbortRequest candidate,
            string candidateTargetSpotId
        ) =>
            string.Equals(request.ActorId, candidate.ActorId, StringComparison.Ordinal)
            && string.Equals(request.HandoffId, candidate.HandoffId, StringComparison.Ordinal)
            && string.Equals(
                Reply.ReservationToken,
                candidate.ReservationToken,
                StringComparison.Ordinal
            )
            && targetSpotId == candidateTargetSpotId;

        public bool Matches(
            ZLinkRemoteActorAdmissionRequest candidate,
            string candidateTargetSpotId
        ) =>
            string.Equals(request.ActorId, candidate.ActorId, StringComparison.Ordinal)
            && string.Equals(request.ActorType, candidate.ActorType, StringComparison.Ordinal)
            && string.Equals(request.HandoffId, candidate.HandoffId, StringComparison.Ordinal)
            && MatchesAdmissionDeadline(request, candidate)
            && request.SourceNodeRid.AsSpan().SequenceEqual(candidate.SourceNodeRid)
            && string.Equals(request.SourceSpotId, candidate.SourceSpotId, StringComparison.Ordinal)
            && string.Equals(
                request.RequestContentType,
                candidate.RequestContentType,
                StringComparison.Ordinal
            )
            && request.Request.AsSpan().SequenceEqual(candidate.Request)
            && targetSpotId == candidateTargetSpotId;

        public bool Matches(ZLinkRemoteActorJoinRequest candidate, string candidateTargetSpotId) =>
            string.Equals(request.ActorId, candidate.ActorId, StringComparison.Ordinal)
            && string.Equals(request.ActorType, candidate.ActorType, StringComparison.Ordinal)
            && string.Equals(request.HandoffId, candidate.HandoffId, StringComparison.Ordinal)
            && request.SourceNodeRid.AsSpan().SequenceEqual(candidate.SourceNodeRid)
            && string.Equals(request.SourceSpotId, candidate.SourceSpotId, StringComparison.Ordinal)
            && string.Equals(
                request.RequestContentType,
                candidate.RequestContentType,
                StringComparison.Ordinal
            )
            && request.Request.AsSpan().SequenceEqual(candidate.Request)
            && targetSpotId == candidateTargetSpotId;
    }

    private sealed class AdmissionExecution(
        ZLinkRemoteActorAdmissionRequest request,
        string targetSpotId
    )
    {
        private readonly TaskCompletionSource<ZLinkRemoteActorAdmissionReply> _result = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public Task<ZLinkRemoteActorAdmissionReply> Task => _result.Task;

        public bool Matches(
            ZLinkRemoteActorAdmissionRequest candidate,
            string candidateTargetSpotId
        ) =>
            targetSpotId == candidateTargetSpotId
            && string.Equals(request.ActorId, candidate.ActorId, StringComparison.Ordinal)
            && string.Equals(request.ActorType, candidate.ActorType, StringComparison.Ordinal)
            && string.Equals(request.HandoffId, candidate.HandoffId, StringComparison.Ordinal)
            && MatchesAdmissionDeadline(request, candidate)
            && request.SourceNodeRid.AsSpan().SequenceEqual(candidate.SourceNodeRid)
            && string.Equals(request.SourceSpotId, candidate.SourceSpotId, StringComparison.Ordinal)
            && string.Equals(
                request.RequestContentType,
                candidate.RequestContentType,
                StringComparison.Ordinal
            )
            && request.Request.AsSpan().SequenceEqual(candidate.Request)
            && request.ActorGeneration == candidate.ActorGeneration
            && request.ActorAuthorityOwnerGeneration == candidate.ActorAuthorityOwnerGeneration
            && request.PredictedPayloadBytes == candidate.PredictedPayloadBytes
            && request.TargetSpotGeneration == candidate.TargetSpotGeneration
            && request.TargetSpotAuthorityOwnerGeneration
                == candidate.TargetSpotAuthorityOwnerGeneration;

        public void Complete(ZLinkRemoteActorAdmissionReply reply) => _result.TrySetResult(reply);

        public void Fail(Exception exception) => _result.TrySetException(exception);
    }

    private static bool MatchesAdmissionDeadline(
        ZLinkRemoteActorAdmissionRequest expected,
        ZLinkRemoteActorAdmissionRequest candidate
    )
    {
        if (expected.Canonical is not null || candidate.Canonical is not null)
            return expected.Canonical == candidate.Canonical;
        return expected.DeadlineUnixTimeMilliseconds == candidate.DeadlineUnixTimeMilliseconds;
    }

    private sealed class TerminalOutcome(
        ZLinkRemoteActorJoinRequest request,
        string targetSpotId,
        ZLinkRemoteActorJoinReply reply,
        TimeSpan? preparedCompletionDeadline
    )
    {
        public ZLinkRemoteActorJoinRequest Request { get; } = request;

        private ZLinkActorHandoffCommitIdentity CommitIdentity { get; } =
            ZLinkActorHandoffCommitIdentity.Capture(request);

        public ZLinkRemoteActorJoinReply Reply { get; set; } = reply;

        public TimeSpan? PreparedCompletionDeadline { get; } = preparedCompletionDeadline;

        public ZLinkActorCommitPhase Phase { get; set; } =
            reply.Accepted ? ZLinkActorCommitPhase.Prepared : ZLinkActorCommitPhase.Rejected;

        public ZLinkRemoteActorHandoffCompletionRequest? Completion { get; set; }

        private TaskCompletionSource TerminalCompletionSource { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task TerminalCompletion => TerminalCompletionSource.Task;

        public void CompleteTerminal() => TerminalCompletionSource.TrySetResult();

        public bool Matches(ZLinkRemoteActorJoinRequest candidate, string candidateTargetSpotId) =>
            targetSpotId == candidateTargetSpotId && CommitIdentity.Matches(candidate);

        public bool Matches(
            ZLinkRemoteActorHandoffCompletionRequest candidate,
            string candidateTargetSpotId,
            bool requireRecordedCompletion = true
        ) =>
            string.Equals(Request.ActorId, candidate.ActorId, StringComparison.Ordinal)
            && string.Equals(Request.HandoffId, candidate.HandoffId, StringComparison.Ordinal)
            && string.Equals(Request.SourceSpotId, candidate.SourceSpotId, StringComparison.Ordinal)
            && Request.SourceNodeRid.AsSpan().SequenceEqual(candidate.SourceNodeRid)
            && targetSpotId == candidateTargetSpotId
            && string.Equals(
                candidate.TargetSpotId,
                candidateTargetSpotId,
                StringComparison.Ordinal
            )
            && (
                ZLinkActorHandoffRequestIdentity.IsDirectTransfer(Request)
                || (
                    BoundSessionRouteMatches(Request, candidate)
                    && (
                        !requireRecordedCompletion
                        || Completion is not null && BoundSessionRouteMatches(Completion, candidate)
                    )
                )
            )
            && (
                !requireRecordedCompletion
                || Completion is not null
                    && Completion.OperationIdHigh == candidate.OperationIdHigh
                    && Completion.OperationIdLow == candidate.OperationIdLow
                    && Completion.CompletionRequested == candidate.CompletionRequested
                    && string.Equals(
                        Completion.ReplyContentType,
                        candidate.ReplyContentType,
                        StringComparison.Ordinal
                    )
                    && (Completion.Reply ?? []).AsSpan().SequenceEqual(candidate.Reply ?? [])
                    && ZLinkActorHandoffRequestIdentity.FramesEqual(
                        Completion.Frames,
                        candidate.Frames
                    )
            );

        private static bool BoundSessionRouteMatches(
            ZLinkRemoteActorJoinRequest left,
            ZLinkRemoteActorHandoffCompletionRequest right
        )
        {
            var leftHasRoute =
                left.BoundSessionNodeRid is { Length: > 0 }
                || left.BoundSessionRid is { Length: > 0 }
                || !string.IsNullOrEmpty(left.BoundSessionBindingToken);
            var rightHasRoute =
                right.BoundSessionNodeRid is { Length: > 0 }
                || right.BoundSessionRid is { Length: > 0 }
                || !string.IsNullOrEmpty(right.BoundSessionBindingToken);
            if (!leftHasRoute && !rightHasRoute)
                return true;
            if (leftHasRoute != rightHasRoute)
                return false;

            return (left.BoundSessionNodeRid ?? [])
                    .AsSpan()
                    .SequenceEqual(right.BoundSessionNodeRid ?? [])
                && (left.BoundSessionRid ?? []).AsSpan().SequenceEqual(right.BoundSessionRid ?? [])
                && string.Equals(
                    left.BoundSessionBindingToken,
                    right.BoundSessionBindingToken,
                    StringComparison.Ordinal
                )
                && left.BoundSessionBindingGeneration == right.BoundSessionBindingGeneration
                && left.BoundSessionObjectGeneration == right.BoundSessionObjectGeneration
                && left.BoundSessionAuthorityOwnerGeneration
                    == right.BoundSessionAuthorityOwnerGeneration
                && string.Equals(
                    left.BoundSessionMeshName,
                    right.BoundSessionMeshName,
                    StringComparison.Ordinal
                )
                && left.BoundSessionTargetNodeGeneration == right.BoundSessionTargetNodeGeneration
                && left.BoundSessionOwnerLeaseGeneration == right.BoundSessionOwnerLeaseGeneration
                && left.BoundSessionOwnerNodeGeneration == right.BoundSessionOwnerNodeGeneration
                && left.BoundSessionAcceptedHighWater == right.BoundSessionAcceptedHighWater
                && string.Equals(
                    left.BoundSessionSessionOwnerId,
                    right.BoundSessionSessionOwnerId,
                    StringComparison.Ordinal
                )
                && left.BoundSessionSessionOwnerLeaseGeneration
                    == right.BoundSessionSessionOwnerLeaseGeneration;
        }

        private static bool BoundSessionRouteMatches(
            ZLinkRemoteActorHandoffCompletionRequest left,
            ZLinkRemoteActorHandoffCompletionRequest right
        ) =>
            (left.BoundSessionNodeRid ?? []).AsSpan().SequenceEqual(right.BoundSessionNodeRid ?? [])
            && (left.BoundSessionRid ?? []).AsSpan().SequenceEqual(right.BoundSessionRid ?? [])
            && string.Equals(
                left.BoundSessionBindingToken,
                right.BoundSessionBindingToken,
                StringComparison.Ordinal
            )
            && left.BoundSessionBindingGeneration == right.BoundSessionBindingGeneration
            && left.BoundSessionObjectGeneration == right.BoundSessionObjectGeneration
            && left.BoundSessionAuthorityOwnerGeneration
                == right.BoundSessionAuthorityOwnerGeneration
            && string.Equals(
                left.BoundSessionMeshName,
                right.BoundSessionMeshName,
                StringComparison.Ordinal
            )
            && left.BoundSessionTargetNodeGeneration == right.BoundSessionTargetNodeGeneration
            && left.BoundSessionOwnerLeaseGeneration == right.BoundSessionOwnerLeaseGeneration
            && left.BoundSessionOwnerNodeGeneration == right.BoundSessionOwnerNodeGeneration
            && left.BoundSessionAcceptedHighWater == right.BoundSessionAcceptedHighWater
            && string.Equals(
                left.BoundSessionSessionOwnerId,
                right.BoundSessionSessionOwnerId,
                StringComparison.Ordinal
            )
            && left.BoundSessionSessionOwnerLeaseGeneration
                == right.BoundSessionSessionOwnerLeaseGeneration;
    }
}

internal sealed class ZLinkActorHandoffCommitIdentity
{
    private readonly ZLinkRemoteActorJoinRequest _request;

    private ZLinkActorHandoffCommitIdentity(ZLinkRemoteActorJoinRequest request)
    {
        _request = request with
        {
            BoundSessionNodeRid = request.BoundSessionNodeRid?.ToArray(),
            BoundSessionRid = request.BoundSessionRid?.ToArray(),
            RelocationInventoryDigest = request.RelocationInventoryDigest.ToArray(),
            Request = request.Request.ToArray(),
            HandoffFrames = [],
            SourceNodeRid = request.SourceNodeRid.ToArray(),
            TargetNodeRid = request.TargetNodeRid?.ToArray(),
            RelocationCoordinatorNodeRid = request.RelocationCoordinatorNodeRid?.ToArray(),
        };
    }

    public static ZLinkActorHandoffCommitIdentity Capture(ZLinkRemoteActorJoinRequest request) =>
        new(request);

    public bool Matches(ZLinkRemoteActorJoinRequest candidate) =>
        ZLinkActorHandoffRequestIdentity.CommitMatches(_request, candidate);
}

internal enum ZLinkActorCommitPhase
{
    Prepared,
    Completing,
    Completed,
    Rejected,
    Expired,
}

internal static class ZLinkActorHandoffRequestIdentity
{
    public static bool Matches(ZLinkRemoteActorJoinRequest left, ZLinkRemoteActorJoinRequest right) =>
        CommitMatches(left, right) && FramesEqual(left.HandoffFrames, right.HandoffFrames);

    public static bool CommitMatches(
        ZLinkRemoteActorJoinRequest left,
        ZLinkRemoteActorJoinRequest right
    ) =>
        DurableJoinMatches(left, right)
        && (IsDirectTransfer(right) || SessionRouteMatches(left, right));

    // Direct transfer restores the Session route from the stream binding.
    // Router handoff takes its Session route from the independent Join request.
    internal static bool IsDirectTransfer(ZLinkRemoteActorJoinRequest request) =>
        ZLinkStandaloneActorRelocationPrecommitCoordinator.IsDirectTransferReference(
            request.RelocationReference,
            request.RelocationChecksumCrc32c
        );

    internal static bool DurableJoinMatches(
        ZLinkRemoteActorJoinRequest left,
        ZLinkRemoteActorJoinRequest right
    ) =>
        string.Equals(left.ActorId, right.ActorId, StringComparison.Ordinal)
            && string.Equals(left.ActorType, right.ActorType, StringComparison.Ordinal)
            && string.Equals(left.HandoffId, right.HandoffId, StringComparison.Ordinal)
            && string.Equals(
                left.RelocationContentType,
                right.RelocationContentType,
                StringComparison.Ordinal
            )
            && string.Equals(
                left.RelocationReference,
                right.RelocationReference,
                StringComparison.Ordinal
            )
            && left.RelocationChecksumCrc32c == right.RelocationChecksumCrc32c
            && left.RelocationAggregateId == right.RelocationAggregateId
            && left.RelocationAggregateGeneration == right.RelocationAggregateGeneration
            && left.RelocationInventoryDigest.AsSpan()
                .SequenceEqual(right.RelocationInventoryDigest)
            && string.Equals(
                left.RequestContentType,
                right.RequestContentType,
                StringComparison.Ordinal
            )
            && left.Request.AsSpan().SequenceEqual(right.Request)
            && string.Equals(left.SourceSpotId, right.SourceSpotId, StringComparison.Ordinal)
            && left.SourceNodeRid.AsSpan().SequenceEqual(right.SourceNodeRid)
            && left.ActorGeneration == right.ActorGeneration
            && left.ActorAuthorityOwnerGeneration == right.ActorAuthorityOwnerGeneration
            && string.Equals(
                left.ReservationToken,
                right.ReservationToken,
                StringComparison.Ordinal
            )
            && left.ReservedPayloadBytes == right.ReservedPayloadBytes
            && BytesEqual(left.TargetNodeRid, right.TargetNodeRid)
            && left.TargetNodeGeneration == right.TargetNodeGeneration
            && left.TargetSpotGeneration == right.TargetSpotGeneration
            && left.TargetAuthorityOwnerGeneration == right.TargetAuthorityOwnerGeneration
            && left.TargetSpotAuthorityOwnerGeneration == right.TargetSpotAuthorityOwnerGeneration
            && string.Equals(
                left.RelocationCoordinatorOwnerId,
                right.RelocationCoordinatorOwnerId,
                StringComparison.Ordinal
            )
            && left.RelocationCoordinatorLeaseGeneration
                == right.RelocationCoordinatorLeaseGeneration
            && BytesEqual(left.RelocationCoordinatorNodeRid, right.RelocationCoordinatorNodeRid)
            && left.RelocationCoordinatorNodeGeneration == right.RelocationCoordinatorNodeGeneration
            && string.Equals(
                left.RelocationCoordinatorExpectedAuthorityStoreVersion,
                right.RelocationCoordinatorExpectedAuthorityStoreVersion,
                StringComparison.Ordinal
            );

    internal static bool SessionRouteMatches(
        ZLinkRemoteActorJoinRequest left,
        ZLinkRemoteActorJoinRequest right
    ) =>
        BytesEqual(left.BoundSessionNodeRid, right.BoundSessionNodeRid)
            && BytesEqual(left.BoundSessionRid, right.BoundSessionRid)
            && string.Equals(
                left.BoundSessionBindingToken,
                right.BoundSessionBindingToken,
                StringComparison.Ordinal
            )
            && left.BoundSessionBindingGeneration == right.BoundSessionBindingGeneration
            && left.BoundSessionObjectGeneration == right.BoundSessionObjectGeneration
            && left.BoundSessionAuthorityOwnerGeneration
                == right.BoundSessionAuthorityOwnerGeneration
            && string.Equals(
                left.BoundSessionMeshName,
                right.BoundSessionMeshName,
                StringComparison.Ordinal
            )
            && left.BoundSessionTargetNodeGeneration == right.BoundSessionTargetNodeGeneration
            && left.BoundSessionOwnerLeaseGeneration == right.BoundSessionOwnerLeaseGeneration
            && left.BoundSessionOwnerNodeGeneration == right.BoundSessionOwnerNodeGeneration
            && left.BoundSessionAcceptedHighWater == right.BoundSessionAcceptedHighWater
            && string.Equals(
                left.BoundSessionSessionOwnerId,
                right.BoundSessionSessionOwnerId,
                StringComparison.Ordinal
            )
            && left.BoundSessionSessionOwnerLeaseGeneration
                == right.BoundSessionSessionOwnerLeaseGeneration;

    public static bool FramesEqual(
        IReadOnlyList<ZLinkActorHandoffFrame> left,
        IReadOnlyList<ZLinkActorHandoffFrame> right
    )
    {
        if (left.Count != right.Count)
            return false;
        for (var index = 0; index < left.Count; index++)
        {
            var a = left[index];
            var b = right[index];
            if (
                a.ArrivalIndex != b.ArrivalIndex
                || a.RequestId != b.RequestId
                || a.Flags != b.Flags
                || a.RouteContext != b.RouteContext
                || !a.ReplyActorNodeRid.AsSpan().SequenceEqual(b.ReplyActorNodeRid)
                || a.ReplyActorGeneration != b.ReplyActorGeneration
                || !a.SourceNodeRid.AsSpan().SequenceEqual(b.SourceNodeRid)
                || !a.SourceSessionRid.AsSpan().SequenceEqual(b.SourceSessionRid)
                || !a.Header.AsSpan().SequenceEqual(b.Header)
                || !a.Body.AsSpan().SequenceEqual(b.Body)
            )
                return false;
        }

        return true;
    }

    private static bool BytesEqual(byte[]? left, byte[]? right) =>
        left is null ? right is null : right is not null && left.AsSpan().SequenceEqual(right);
}
