using System.Collections.Concurrent;

namespace Zlink.Framework.Runtime.Spots;

/// <summary>
/// The Instance Spot reservations of one activation target (Location runtime §7.1). The target
/// makes the reservation ID before the request, so the ID tells its own reservation after a lost
/// answer, and it removes every reservation of its own that did not become Ready.
/// </summary>
internal sealed class ZLinkInstanceSpotReservations(
    IZLinkLocationRepository store,
    Func<ZLinkLocationOwnerToken> owner
)
{
    private static readonly TimeSpan ResubmitDelay = TimeSpan.FromMilliseconds(100);
    private readonly ConcurrentDictionary<string, Submission> _unsettled = new(
        StringComparer.Ordinal
    );
    private int _settling;

    /// <summary>
    /// Reserves the object. When an answer is lost, the authority decides: its own reservation goes
    /// on, another one wins, and Missing is submitted again while the operation may still start.
    /// </summary>
    internal async ValueTask<ZLinkObjectReserveResult> ReserveAsync(
        ZLinkObjectReservationRequest request,
        CancellationToken cancellationToken
    )
    {
        var submission = new Submission(
            request.Key,
            Guid.NewGuid().ToString("N"),
            request.TargetOwner
        );
        request = request with
        {
            ReservationId = submission.ReservationId,
            OnReserving = generation => submission.ObjectGeneration = generation,
        };
        try
        {
            while (true)
            {
                try
                {
                    var result = await store
                        .ReserveAsync(request, cancellationToken)
                        .ConfigureAwait(false);
                    if (result is ZLinkObjectReserveResult.Reserved)
                        submission.AnswerLost = false;
                    if (
                        !submission.AnswerLost
                        || result
                            is not (
                                ZLinkObjectReserveResult.Conflict
                                or ZLinkObjectReserveResult.PlacementCapacityExhausted
                            )
                    )
                        return result;
                }
                catch (Exception error) when (submission.ObjectGeneration != 0)
                {
                    submission.AnswerLost = true;
                    if (cancellationToken.IsCancellationRequested)
                        throw;
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"reservation answer lost for '{request.Key.Value}': {error.Message}"
                    );
                }

                var current = await store
                    .ReadAuthorityAsync(request.Key, cancellationToken)
                    .ConfigureAwait(false);
                if (current is ZLinkAuthorityReadResult.Found { Snapshot: var snapshot })
                {
                    if (submission.Find(snapshot) is not { } own)
                        return new ZLinkObjectReserveResult.Conflict(current);
                    if (owner() != submission.Owner)
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "The owner lease of the reservation ended.",
                            ZLinkRetryAdvice.RetryAfterBackoff
                        );
                    submission.AnswerLost = false;
                    return new ZLinkObjectReserveResult.Reserved(own);
                }
                await Task.Delay(ResubmitDelay, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (submission.AnswerLost)
                await ReleaseAsync(submission).ConfigureAwait(false);
        }
    }

    /// <summary>Removes a reservation that did not become Ready.</summary>
    internal ValueTask ReleaseAsync(ZLinkObjectReservation reservation) =>
        ReleaseAsync(
            new Submission(reservation.Key, reservation.ReservationVersion, reservation.TargetOwner)
            {
                ObjectGeneration = reservation.ObjectGeneration,
                WasReserved = true,
            }
        );

    // A submitted write can take effect after its operation ended, so one Missing settles nothing.
    private ValueTask ReleaseAsync(Submission submission)
    {
        _unsettled[submission.ReservationId] = submission;
        return SettleAsync(submission);
    }

    internal bool HasUnsettled => !_unsettled.IsEmpty;

    /// <summary>
    /// Runs at each owner lease renewal, so this needs no timer of its own. A renewal during a run
    /// leaves the rest to the next one.
    /// </summary>
    internal async ValueTask SettleAsync()
    {
        if (Interlocked.Exchange(ref _settling, 1) != 0)
            return;
        try
        {
            foreach (var submission in _unsettled.Values)
                await SettleAsync(submission).ConfigureAwait(false);
        }
        finally
        {
            Volatile.Write(ref _settling, 0);
        }
    }

    private async ValueTask SettleAsync(Submission submission)
    {
        try
        {
            if (await IsSettledAsync(submission).ConfigureAwait(false))
                _unsettled.TryRemove(submission.ReservationId, out _);
        }
        catch (Exception error)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"reservation '{submission.Key.Value}' is not settled yet: {error.Message}"
            );
        }
    }

    private async ValueTask<bool> IsSettledAsync(Submission submission)
    {
        // §6.1 releases the reservation of an ended lease.
        if (owner() != submission.Owner)
            return true;
        if (
            await store
                .ReadAuthorityAsync(submission.Key, CancellationToken.None)
                .ConfigureAwait(false)
            is not ZLinkAuthorityReadResult.Found { Snapshot: var snapshot }
        )
            return submission.WasReserved;
        if (submission.Find(snapshot) is { } own)
        {
            submission.WasReserved = true;
            return await store.AbortAsync(own, CancellationToken.None).ConfigureAwait(false)
                is ZLinkObjectAbortResult.Aborted
                    or ZLinkObjectAbortResult.AlreadyAborted;
        }
        // Every reservation takes the next object generation, and the submitted write requires the
        // one it read. Once another object has it, that write can no longer take effect.
        return submission.WasReserved || snapshot.ObjectGeneration >= submission.ObjectGeneration;
    }

    private sealed class Submission(
        ZLinkAuthorityKey key,
        string reservationId,
        ZLinkLocationOwnerToken owner
    )
    {
        internal ZLinkAuthorityKey Key { get; } = key;
        internal string ReservationId { get; } = reservationId;
        internal ZLinkLocationOwnerToken Owner { get; } = owner;

        /// <summary>The generation of the last write, or zero while nothing was submitted.</summary>
        internal ulong ObjectGeneration { get; set; }

        internal bool AnswerLost { get; set; }

        /// <summary>The write took effect, so an authority without it says that it is gone.</summary>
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
