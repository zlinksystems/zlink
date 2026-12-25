// SPDX-License-Identifier: Elastic-2.0

using System.Collections.Concurrent;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Shared target-side Reserve submission, unsettled reservation tracking (cleaned up on owner
/// lease renewal without a dedicated timer), and final-result/abort settlement for Actor,
/// User Spot, and Instance Spot creation (Location runtime §7 and §7.1).
/// </summary>
internal sealed class ZLinkTargetReservationTracker(
    IZLinkLocationRepository store,
    Func<bool> isHostOpen
)
{
    private readonly ConcurrentDictionary<string, Submission> _unsettled = new(
        StringComparer.Ordinal
    );
    private int _settling;

    internal bool HasUnsettled => !_unsettled.IsEmpty;

    internal Submission Track(
        ZLinkAuthorityKey key,
        string reservationId,
        ZLinkLocationOwnerToken owner,
        ZLinkCreationOperationId? operationId
    )
    {
        var submission = new Submission(key, reservationId, owner, operationId);
        return submission;
    }

    internal void MarkUnsettled(Submission submission) =>
        _unsettled[submission.ReservationId] = submission;

    internal void ClearUnsettled(Submission submission) =>
        _unsettled.TryRemove(submission.ReservationId, out _);

    /// <summary>
    /// Runs on each owner lease renewal so delayed reservation writes are cleaned up without
    /// creating a separate timer (Location runtime §7.1).
    /// </summary>
    internal async ValueTask SettleUnsettledAsync(Func<ZLinkLocationOwnerToken?> currentOwner)
    {
        if (_unsettled.IsEmpty || Interlocked.Exchange(ref _settling, 1) != 0)
            return;
        try
        {
            foreach (var submission in _unsettled.Values)
                await SettleOneAsync(submission, currentOwner).ConfigureAwait(false);
        }
        finally
        {
            Volatile.Write(ref _settling, 0);
        }
    }

    internal async ValueTask SettleOneAsync(
        Submission submission,
        Func<ZLinkLocationOwnerToken?> currentOwner
    )
    {
        try
        {
            if (await IsSettledAsync(submission, currentOwner).ConfigureAwait(false))
                _unsettled.TryRemove(submission.ReservationId, out _);
        }
        catch (Exception error)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"reservation '{submission.Key.Value}' cleanup pending: {error.Message}"
            );
        }
    }

    private async ValueTask<bool> IsSettledAsync(
        Submission submission,
        Func<ZLinkLocationOwnerToken?> currentOwner
    )
    {
        // §6.1 handles a reservation whose owner lease already ended.
        if (!isHostOpen() || currentOwner() != submission.Owner)
            return true;
        var authority = await store
            .ReadAuthorityAsync(submission.Key, CancellationToken.None)
            .ConfigureAwait(false);
        if (authority is not ZLinkAuthorityReadResult.Found { Snapshot: var snapshot })
            return submission.WasReserved || submission.SubmittedObjectGeneration == 0;
        if (submission.Find(snapshot) is { } own)
        {
            submission.WasReserved = true;
            var aborted = await store.AbortAsync(own, CancellationToken.None).ConfigureAwait(false);
            return aborted
                is ZLinkObjectAbortResult.Aborted
                    or ZLinkObjectAbortResult.AlreadyAborted;
        }
        // Every reservation takes the next object generation, and the submitted write requires
        // the one it read. Once another object has that generation or higher, the old write can
        // no longer apply.
        return submission.WasReserved
            || (
                submission.SubmittedObjectGeneration != 0
                && snapshot.ObjectGeneration >= submission.SubmittedObjectGeneration
            );
    }

    internal sealed class Submission(
        ZLinkAuthorityKey key,
        string reservationId,
        ZLinkLocationOwnerToken owner,
        ZLinkCreationOperationId? operationId
    )
    {
        internal ZLinkAuthorityKey Key { get; } = key;
        internal string ReservationId { get; } = reservationId;
        internal ZLinkLocationOwnerToken Owner { get; } = owner;
        internal ZLinkCreationOperationId? OperationId { get; } = operationId;
        internal ulong SubmittedObjectGeneration { get; set; }
        internal bool AnswerLost { get; set; }
        internal bool WasReserved { get; set; }

        internal ZLinkObjectReservation? Find(ZLinkAuthoritySnapshot snapshot) =>
            snapshot.ReservedCreation?.ReservationId == ReservationId
                ? new ZLinkObjectReservation(
                    Key,
                    snapshot.StoreVersion,
                    snapshot.ObjectGeneration,
                    snapshot.AuthorityOwnerGeneration,
                    ReservationId,
                    snapshot.Allocation.Descriptor,
                    snapshot.Allocation.DescriptorLifecycleGeneration,
                    new ZLinkLocationOwnerToken(snapshot.OwnerId, snapshot.OwnerLeaseGeneration)
                )
                : null;
    }
}

/// <summary>
/// Target-side Reserve and creation settlement rules (Location runtime §7, §7.1).
/// </summary>
internal static class ZLinkTargetReservation
{
    private const int InitialRetryDelayMs = 10;
    private const int MaxRetryDelayMs = 1000;

    /// <summary>
    /// Internal signal instructing transport dispatch not to send a reply when the target's owner
    /// lease or lifecycle ended before an unconfirmed final-result write could be verified (§7).
    /// </summary>
    internal sealed class OutcomeUnconfirmedException()
        : Exception("Target owner lease or lifecycle ended before creation outcome was confirmed.");

    internal enum ReserveOutcomeKind : byte
    {
        Reserved = 1,
        TerminalFound = 2,
        NotOwnReservation = 3,
        CapacityExhausted = 4,
        TypeMismatch = 5,
        GenerationExhausted = 6,
    }

    internal readonly record struct ReserveOutcome(
        ReserveOutcomeKind Kind,
        ZLinkObjectReservation? Reservation = null,
        ZLinkCreationTerminalRecord? Terminal = null,
        ZLinkAuthoritySnapshot? ExistingAuthority = null
    );

    internal enum SettleOutcomeKind : byte
    {
        Applied = 1,
        TerminalFound = 2,
        ReservationEnded = 3,
        LeaseEnded = 4,
    }

    internal readonly record struct SettleOutcome(
        SettleOutcomeKind Kind,
        ZLinkCreationTerminalRecord? Terminal = null,
        ZLinkAuthoritySnapshot? Committed = null
    );

    internal static async ValueTask<ReserveOutcome> ReserveAsync(
        IZLinkLocationRepository store,
        ZLinkTargetReservationTracker tracker,
        ZLinkObjectReservationRequest request,
        Func<bool> isTargetLive,
        CancellationToken deadlineToken
    )
    {
        var reservationId = request.ReservationId ?? Guid.NewGuid().ToString("N");
        var submission = tracker.Track(
            request.Key,
            reservationId,
            request.TargetOwner,
            request.OperationId
        );
        request = request with
        {
            ReservationId = reservationId,
            OnReserving = generation =>
            {
                if (
                    submission.SubmittedObjectGeneration == 0
                    || generation < submission.SubmittedObjectGeneration
                )
                    submission.SubmittedObjectGeneration = generation;
            },
        };
        var delayMs = InitialRetryDelayMs;
        try
        {
            while (true)
            {
                deadlineToken.ThrowIfCancellationRequested();
                if (!isTargetLive())
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "Target owner lease or lifecycle is not active.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    );

                Exception? failure = null;
                ZLinkObjectReserveResult? result = null;
                try
                {
                    result = await store.ReserveAsync(request, deadlineToken).ConfigureAwait(false);
                }
                catch (ZLinkFrameworkException dataLost)
                    when (dataLost.Kind == ZLinkFrameworkErrorKind.DataLost)
                {
                    throw;
                }
                catch (OperationCanceledException) when (deadlineToken.IsCancellationRequested)
                {
                    if (submission.SubmittedObjectGeneration != 0)
                        submission.AnswerLost = true;
                    throw;
                }
                catch (Exception error)
                {
                    if (submission.SubmittedObjectGeneration == 0)
                        throw;
                    submission.AnswerLost = true;
                    failure = error;
                }

                if (result is ZLinkObjectReserveResult.Reserved reserved)
                {
                    submission.WasReserved = true;
                    if (!isTargetLive())
                    {
                        await AbortLostTargetReservationAsync(
                                store,
                                submission,
                                reserved.Reservation
                            )
                            .ConfigureAwait(false);
                    }
                    submission.AnswerLost = false;
                    return new(ReserveOutcomeKind.Reserved, reserved.Reservation);
                }
                if (result is ZLinkObjectReserveResult.PlacementCapacityExhausted)
                    return new(ReserveOutcomeKind.CapacityExhausted);
                if (result is ZLinkObjectReserveResult.TypeMismatch mismatch)
                {
                    if (
                        submission.SubmittedObjectGeneration != 0
                        && mismatch.Current.ObjectGeneration >= submission.SubmittedObjectGeneration
                    )
                        submission.AnswerLost = false;
                    return new(
                        ReserveOutcomeKind.TypeMismatch,
                        ExistingAuthority: mismatch.Current
                    );
                }
                if (result is ZLinkObjectReserveResult.GenerationExhausted)
                    return new(ReserveOutcomeKind.GenerationExhausted);
                if (result is ZLinkObjectReserveResult.AlreadyExists existing)
                {
                    if (submission.Find(existing.Current) is { } ownExisting)
                    {
                        submission.WasReserved = true;
                        if (!isTargetLive())
                        {
                            await AbortLostTargetReservationAsync(store, submission, ownExisting)
                                .ConfigureAwait(false);
                        }
                        submission.AnswerLost = false;
                        return new(ReserveOutcomeKind.Reserved, ownExisting);
                    }
                    // Spec §7: if this same operation already recorded a creation terminal
                    // (e.g. a duplicate retry after Created), return the stored terminal instead
                    // of reporting a stale authority conflict.
                    if (request.OperationId is { } opId)
                    {
                        var existingTerminal = await store
                            .ReadCreationTerminalAsync(opId, deadlineToken)
                            .ConfigureAwait(false);
                        if (existingTerminal is ZLinkCreationTerminalReadResult.Found found)
                        {
                            submission.AnswerLost = false;
                            return new(ReserveOutcomeKind.TerminalFound, Terminal: found.Record);
                        }
                    }
                    if (
                        submission.SubmittedObjectGeneration != 0
                        && existing.Current.ObjectGeneration >= submission.SubmittedObjectGeneration
                    )
                        submission.AnswerLost = false;
                    return new(
                        ReserveOutcomeKind.NotOwnReservation,
                        ExistingAuthority: existing.Current
                    );
                }

                // Conflict or unanswered Reserve: read authority FIRST, then creation terminal (§7).
                deadlineToken.ThrowIfCancellationRequested();
                ZLinkAuthorityReadResult authorityRead;
                ZLinkCreationTerminalReadResult? terminalRead = null;
                try
                {
                    authorityRead = await store
                        .ReadAuthorityAsync(request.Key, deadlineToken)
                        .ConfigureAwait(false);
                    if (request.OperationId is { } operationId)
                        terminalRead = await store
                            .ReadCreationTerminalAsync(operationId, deadlineToken)
                            .ConfigureAwait(false);
                }
                catch (ZLinkFrameworkException dataLost)
                    when (dataLost.Kind == ZLinkFrameworkErrorKind.DataLost)
                {
                    throw;
                }
                catch (OperationCanceledException) when (deadlineToken.IsCancellationRequested)
                {
                    throw;
                }
                catch
                {
                    // Store read failed while recovering: retry with backoff while deadline remains.
                    await Task.Delay(delayMs, deadlineToken).ConfigureAwait(false);
                    delayMs = Math.Min(MaxRetryDelayMs, delayMs * 2);
                    continue;
                }

                if (terminalRead is ZLinkCreationTerminalReadResult.Found foundTerminal)
                {
                    submission.AnswerLost = false;
                    return new(ReserveOutcomeKind.TerminalFound, Terminal: foundTerminal.Record);
                }

                if (authorityRead is ZLinkAuthorityReadResult.Found { Snapshot: var snapshot })
                {
                    if (submission.Find(snapshot) is { } own)
                    {
                        submission.WasReserved = true;
                        if (!isTargetLive())
                        {
                            await AbortLostTargetReservationAsync(store, submission, own)
                                .ConfigureAwait(false);
                        }
                        submission.AnswerLost = false;
                        return new(ReserveOutcomeKind.Reserved, own);
                    }
                    if (
                        submission.SubmittedObjectGeneration != 0
                        && snapshot.ObjectGeneration >= submission.SubmittedObjectGeneration
                    )
                        submission.AnswerLost = false;
                    return new(ReserveOutcomeKind.NotOwnReservation, ExistingAuthority: snapshot);
                }

                if (!isTargetLive())
                {
                    if (failure is not null)
                        throw failure;
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "Target owner lease or lifecycle is not active.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    );
                }

                // Spec §7: before resubmitting after Conflict(Missing) with no terminal, verify
                // the target descriptor is still eligible; if it moved out of Serving (or lost
                // weight/capability/generation/owner), return RouteNotConnected so the source
                // excludes this host run generation and selects a new record.
                if (result is ZLinkObjectReserveResult.Conflict)
                {
                    ZLinkMeshNodeDescriptor? descriptor = null;
                    var listed = false;
                    try
                    {
                        string? continuation = null;
                        do
                        {
                            var page = await store
                                .ListMeshNodesAsync(
                                    request.TargetDescriptor.MeshName,
                                    new ZLinkPageRequest(100, continuation),
                                    deadlineToken
                                )
                                .ConfigureAwait(false);
                            descriptor = page.Items.FirstOrDefault(item =>
                                item.Rid == request.TargetDescriptor.Rid
                            );
                            continuation = descriptor is null ? page.ContinuationToken : null;
                        } while (continuation is not null);
                        listed = true;
                    }
                    catch (ZLinkFrameworkException dataLost)
                        when (dataLost.Kind == ZLinkFrameworkErrorKind.DataLost)
                    {
                        throw;
                    }
                    catch (OperationCanceledException) when (deadlineToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch
                    {
                        // Store read failed while checking eligibility: back off and retry.
                    }
                    if (
                        listed
                        && (
                            descriptor is null
                            || descriptor.LifecycleGeneration
                                != request.TargetNodeLifecycleGeneration
                            || descriptor.OwnerId != request.TargetOwner.OwnerId
                            || descriptor.LeaseGeneration != request.TargetOwner.LeaseGeneration
                            || descriptor.ObjectRole != ZLinkMeshNodeObjectRole.Server
                            || descriptor.State != ZLinkFrameworkRuntimeState.Serving
                            || descriptor.PlacementWeight <= 0
                            || !descriptor.ObjectCapabilities.Any(capability =>
                                capability.ObjectKind == request.ObjectKind
                                && string.Equals(
                                    capability.StableType,
                                    request.StableType,
                                    StringComparison.Ordinal
                                )
                            )
                        )
                    )
                        return new(ReserveOutcomeKind.CapacityExhausted);
                }

                await Task.Delay(delayMs, deadlineToken).ConfigureAwait(false);
                delayMs = Math.Min(MaxRetryDelayMs, delayMs * 2);
            }
        }
        finally
        {
            if (submission.AnswerLost)
                tracker.MarkUnsettled(submission);
        }
    }

    private static async ValueTask AbortLostTargetReservationAsync(
        IZLinkLocationRepository store,
        ZLinkTargetReservationTracker.Submission submission,
        ZLinkObjectReservation reservation
    )
    {
        ZLinkObjectAbortResult? aborted = null;
        try
        {
            aborted = await store
                .AbortAsync(reservation, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch
        {
            // Abort failed or lost its answer: leave AnswerLost set and send no reply.
        }
        if (aborted is ZLinkObjectAbortResult.Aborted or ZLinkObjectAbortResult.AlreadyAborted)
        {
            submission.AnswerLost = false;
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Target owner lease or lifecycle changed after reservation.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        }
        submission.AnswerLost = true;
        throw new OutcomeUnconfirmedException();
    }

    /// <summary>
    /// Settles a final-result write (Created / Rejected / Failed) or an abort without terminal.
    /// Has NO deadline: retries after Conflict or lost response by reading authority FIRST, then
    /// the creation terminal, until the write is confirmed, a terminal is observed, the reservation
    /// ends, or the target owner lease / lifecycle ends (§7).
    /// </summary>
    internal static async ValueTask<SettleOutcome> SettleAsync<TResult>(
        IZLinkLocationRepository store,
        ZLinkObjectReservation reservation,
        ZLinkCreationOperationId? operationId,
        Func<bool> isTargetLive,
        Func<ZLinkObjectReservation, CancellationToken, ValueTask<TResult>> submitWrite,
        Func<TResult, bool> isApplied,
        Func<TResult, ZLinkCreationTerminalRecord?> terminalOf,
        Func<TResult, ZLinkAuthoritySnapshot?> committedOf,
        CancellationToken hostStopping = default,
        bool expectActiveOnApply = false
    )
    {
        var delayMs = InitialRetryDelayMs;
        while (true)
        {
            if (!isTargetLive() || hostStopping.IsCancellationRequested)
                return new(SettleOutcomeKind.LeaseEnded);

            try
            {
                var result = await submitWrite(reservation, hostStopping).ConfigureAwait(false);
                if (terminalOf(result) is { } alreadyCompleted)
                {
                    ZLinkAuthoritySnapshot? committed = null;
                    var authorityReadOk = true;
                    try
                    {
                        if (
                            await store
                                .ReadAuthorityAsync(reservation.Key, hostStopping)
                                .ConfigureAwait(false)
                                is ZLinkAuthorityReadResult.Found { Snapshot: var ready }
                            && ready.Allocation.State == ZLinkPlacementAllocationState.Active
                            && ready.ObjectGeneration == reservation.ObjectGeneration
                            && ready.AuthorityOwnerGeneration
                                == reservation.AuthorityOwnerGeneration
                        )
                            committed = ready;
                    }
                    catch (ZLinkFrameworkException dataLost)
                        when (dataLost.Kind == ZLinkFrameworkErrorKind.DataLost)
                    {
                        throw;
                    }
                    catch
                    {
                        authorityReadOk = false;
                    }
                    if (authorityReadOk)
                    {
                        if (!isTargetLive() || hostStopping.IsCancellationRequested)
                            return new(SettleOutcomeKind.LeaseEnded);
                        return new(
                            SettleOutcomeKind.TerminalFound,
                            Terminal: alreadyCompleted,
                            Committed: committed
                        );
                    }
                }
                else if (isApplied(result))
                {
                    return new(SettleOutcomeKind.Applied, Committed: committedOf(result));
                }
            }
            catch (Exception error)
                when (!ZLinkLocationStoreFailure.IsIndeterminate(error, hostStopping))
            {
                if (hostStopping.IsCancellationRequested)
                    return new(SettleOutcomeKind.LeaseEnded);
                throw;
            }
            catch
            {
                // Lost response / transient error: fall through to authority -> terminal verification.
            }

            if (!isTargetLive() || hostStopping.IsCancellationRequested)
                return new(SettleOutcomeKind.LeaseEnded);

            ZLinkAuthorityReadResult authorityRead;
            ZLinkCreationTerminalReadResult? terminalRead = null;
            try
            {
                authorityRead = await store
                    .ReadAuthorityAsync(reservation.Key, hostStopping)
                    .ConfigureAwait(false);
                if (operationId is { } op)
                    terminalRead = await store
                        .ReadCreationTerminalAsync(op, hostStopping)
                        .ConfigureAwait(false);
            }
            catch (ZLinkFrameworkException dataLost)
                when (dataLost.Kind == ZLinkFrameworkErrorKind.DataLost)
            {
                throw;
            }
            catch
            {
                if (!isTargetLive() || hostStopping.IsCancellationRequested)
                    return new(SettleOutcomeKind.LeaseEnded);
                await DelayAsync(delayMs, hostStopping).ConfigureAwait(false);
                delayMs = Math.Min(MaxRetryDelayMs, delayMs * 2);
                continue;
            }

            // A read that finishes after the owner lease or lifecycle ended gives no answer (§7).
            if (!isTargetLive() || hostStopping.IsCancellationRequested)
                return new(SettleOutcomeKind.LeaseEnded);

            if (terminalRead is ZLinkCreationTerminalReadResult.Found foundTerminal)
            {
                var committed =
                    authorityRead is ZLinkAuthorityReadResult.Found { Snapshot: var ready }
                    && ready.Allocation.State == ZLinkPlacementAllocationState.Active
                    && ready.ObjectGeneration == reservation.ObjectGeneration
                    && ready.AuthorityOwnerGeneration == reservation.AuthorityOwnerGeneration
                        ? ready
                        : null;
                return new(
                    SettleOutcomeKind.TerminalFound,
                    Terminal: foundTerminal.Record,
                    Committed: committed
                );
            }

            if (
                expectActiveOnApply
                && authorityRead is ZLinkAuthorityReadResult.Found { Snapshot: var active }
                && active.Allocation.State == ZLinkPlacementAllocationState.Active
                && active.ObjectGeneration == reservation.ObjectGeneration
                && active.AuthorityOwnerGeneration == reservation.AuthorityOwnerGeneration
            )
            {
                // Created write applied without retaining an expired terminal (§7): the active
                // authority matches this exact reservation, so publish the local object.
                return new(SettleOutcomeKind.Applied, Committed: active);
            }

            if (
                authorityRead is ZLinkAuthorityReadResult.Found { Snapshot: var snapshot }
                && snapshot.Allocation.State == ZLinkPlacementAllocationState.Reserved
                && snapshot.ReservedCreation?.ReservationId == reservation.ReservationVersion
                && snapshot.ObjectGeneration == reservation.ObjectGeneration
                && snapshot.AuthorityOwnerGeneration == reservation.AuthorityOwnerGeneration
            )
            {
                // Reservation still stands: resubmit the exact same decided result without
                // re-running the factory callback, using the latest Store version.
                reservation = reservation with
                {
                    StoreVersion = snapshot.StoreVersion,
                };
                await DelayAsync(delayMs, hostStopping).ConfigureAwait(false);
                delayMs = Math.Min(MaxRetryDelayMs, delayMs * 2);
                continue;
            }

            // No terminal and authority is not our reservation: reservation ended, earlier write
            // cannot apply (§7).
            return new(SettleOutcomeKind.ReservationEnded);
        }
    }

    /// <summary>
    /// Runs <see cref="SettleAsync"/> detached on the host runtime so caller cancellation or
    /// deadline does not stop settlement or leak admission; calls <paramref name="conclude"/>
    /// exactly once when settlement finishes (or when the host stops). Shutdown stops this
    /// fire-and-forget settlement immediately because no caller is waiting for its result.
    /// </summary>
    internal static Task<SettleOutcome> SettleDetachedAsync<TResult>(
        ZLinkFrameworkRuntime runtime,
        IZLinkLocationRepository store,
        ZLinkObjectReservation reservation,
        ZLinkCreationOperationId? operationId,
        Func<bool> isTargetLive,
        Func<ZLinkObjectReservation, CancellationToken, ValueTask<TResult>> submitWrite,
        Func<TResult, bool> isApplied,
        Func<TResult, ZLinkCreationTerminalRecord?> terminalOf,
        Func<TResult, ZLinkAuthoritySnapshot?> committedOf,
        Func<SettleOutcome?, ValueTask> conclude,
        bool expectActiveOnApply = false
    ) =>
        SettleDetachedCoreAsync(
            runtime,
            store,
            reservation,
            operationId,
            isTargetLive,
            submitWrite,
            isApplied,
            terminalOf,
            committedOf,
            conclude,
            callerAlreadyEnded: true,
            expectActiveOnApply
        );

    /// <summary>
    /// Runs <see cref="SettleAsync"/> detached on the host runtime while a caller awaits its
    /// result. Starting shutdown alone does not cancel the settlement; once the caller stops
    /// waiting and shutdown has started, detached retries stop promptly so shutdown can release
    /// admission. The host stop token always stops settlement.
    /// </summary>
    internal static async Task<SettleOutcome> SettleDetachedForCallerAsync<TResult>(
        ZLinkFrameworkRuntime runtime,
        IZLinkLocationRepository store,
        ZLinkObjectReservation reservation,
        ZLinkCreationOperationId? operationId,
        Func<bool> isTargetLive,
        Func<ZLinkObjectReservation, CancellationToken, ValueTask<TResult>> submitWrite,
        Func<TResult, bool> isApplied,
        Func<TResult, ZLinkCreationTerminalRecord?> terminalOf,
        Func<TResult, ZLinkAuthoritySnapshot?> committedOf,
        Func<SettleOutcome?, ValueTask> conclude,
        CancellationToken callerCancellationToken,
        bool expectActiveOnApply = false
    )
    {
        var shutdownToken = runtime.DrainAdmission.ShutdownToken;
        var callerEnded = 0;
        var doneCount = 0;
        var detachedStop = new CancellationTokenSource();
        var outcome = new TaskCompletionSource<SettleOutcome>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        if (!runtime.TryRunDetached("creation-settlement", RunAsync))
            _ = RunStoppedAsync();
        try
        {
            return await outcome.Task.WaitAsync(callerCancellationToken).ConfigureAwait(false);
        }
        finally
        {
            Volatile.Write(ref callerEnded, 1);
            TryCancelOnDetachedShutdown();
            if (Interlocked.Increment(ref doneCount) == 2)
                detachedStop.Dispose();
        }

        void TryCancelOnDetachedShutdown()
        {
            if (Volatile.Read(ref callerEnded) == 0 || !shutdownToken.IsCancellationRequested)
                return;
            try
            {
                detachedStop.Cancel();
            }
            catch
            {
                // Shutdown cancellation is best effort and must not mask the caller outcome.
            }
        }

        async Task RunStoppedAsync()
        {
            try
            {
                await RunAsync(new CancellationToken(canceled: true)).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception failure)
            {
                runtime.ErrorSink.ReportRuntimeTaskException("creation-settlement", failure);
            }
        }

        async ValueTask RunAsync(CancellationToken stopping)
        {
            try
            {
                SettleOutcome settled;
                try
                {
                    using var stop = CancellationTokenSource.CreateLinkedTokenSource(
                        stopping,
                        detachedStop.Token
                    );
                    using var shutdownReg = shutdownToken.Register(TryCancelOnDetachedShutdown);
                    TryCancelOnDetachedShutdown();
                    settled = await SettleAsync(
                            store,
                            reservation,
                            operationId,
                            isTargetLive,
                            submitWrite,
                            isApplied,
                            terminalOf,
                            committedOf,
                            stop.Token,
                            expectActiveOnApply
                        )
                        .ConfigureAwait(false);
                }
                catch
                {
                    await conclude(null).ConfigureAwait(false);
                    throw;
                }
                await conclude(settled).ConfigureAwait(false);
                outcome.TrySetResult(settled);
            }
            catch (Exception failure)
            {
                outcome.TrySetException(failure);
                _ = outcome.Task.Exception;
                throw;
            }
            finally
            {
                if (Interlocked.Increment(ref doneCount) == 2)
                    detachedStop.Dispose();
            }
        }
    }

    private static Task<SettleOutcome> SettleDetachedCoreAsync<TResult>(
        ZLinkFrameworkRuntime runtime,
        IZLinkLocationRepository store,
        ZLinkObjectReservation reservation,
        ZLinkCreationOperationId? operationId,
        Func<bool> isTargetLive,
        Func<ZLinkObjectReservation, CancellationToken, ValueTask<TResult>> submitWrite,
        Func<TResult, bool> isApplied,
        Func<TResult, ZLinkCreationTerminalRecord?> terminalOf,
        Func<TResult, ZLinkAuthoritySnapshot?> committedOf,
        Func<SettleOutcome?, ValueTask> conclude,
        bool callerAlreadyEnded,
        bool expectActiveOnApply
    )
    {
        var outcome = new TaskCompletionSource<SettleOutcome>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        if (!runtime.TryRunDetached("creation-settlement", RunAsync))
            _ = RunStoppedAsync();
        return outcome.Task;

        async Task RunStoppedAsync()
        {
            try
            {
                await RunAsync(new CancellationToken(canceled: true)).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception failure)
            {
                runtime.ErrorSink.ReportRuntimeTaskException("creation-settlement", failure);
            }
        }

        async ValueTask RunAsync(CancellationToken stopping)
        {
            try
            {
                SettleOutcome settled;
                try
                {
                    using var stop = callerAlreadyEnded
                        ? CancellationTokenSource.CreateLinkedTokenSource(
                            stopping,
                            runtime.DrainAdmission.ShutdownToken
                        )
                        : null;
                    settled = await SettleAsync(
                            store,
                            reservation,
                            operationId,
                            isTargetLive,
                            submitWrite,
                            isApplied,
                            terminalOf,
                            committedOf,
                            stop?.Token ?? stopping,
                            expectActiveOnApply
                        )
                        .ConfigureAwait(false);
                }
                catch
                {
                    await conclude(null).ConfigureAwait(false);
                    throw;
                }
                await conclude(settled).ConfigureAwait(false);
                outcome.TrySetResult(settled);
            }
            catch (Exception failure)
            {
                outcome.TrySetException(failure);
                _ = outcome.Task.Exception;
                throw;
            }
        }
    }

    private static async Task DelayAsync(int delayMs, CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(delayMs, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
    }
}
