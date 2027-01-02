using System.Diagnostics.CodeAnalysis;
using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Decides whether this host may run its objects (Location runtime §5.1). No other class decides
/// it. The class knows no Store, socket or timer: it takes events as method calls and returns the
/// decision as a value. One lock guards all state, and only calculations run inside it.
/// </summary>
/// <remarks>
/// Discarding is not a state but an increase of <see cref="Judgment.Term"/>. An object keeps the
/// term in which its creation started; a different current term means the object is discarded. One
/// write therefore discards every object, and opening again never revives an old one.
/// </remarks>
internal sealed class ZLinkExecutionRight
{
    /// <summary>Rule 2: a renewal started later than this does not postpone the known expiry.</summary>
    internal static readonly TimeSpan UnresolvedRenewalWindow = TimeSpan.FromSeconds(10);

    /// <summary>Rule 3: how long a host that closed alone waits before it discards.</summary>
    internal static readonly TimeSpan AloneDiscardDelay = TimeSpan.FromSeconds(15);

    /// <summary>Rule 4: how long the confirmation after a stall may keep the host closed.</summary>
    internal static readonly TimeSpan StallConfirmationLimit = TimeSpan.FromSeconds(15);

    /// <summary>The confirmation number of a probe that no stall asked for.</summary>
    internal const long NoConfirmation = 0;

    /// <param name="ValidUntil">
    /// The earliest time at which the clock alone can change the judgment, if it can.
    /// </param>
    /// <param name="LastOpenedAt">The latest transition into the open state, retained while paused.</param>
    internal sealed record Judgment(
        bool IsOpen,
        long Term,
        ZLinkElapsedPoint? ValidUntil,
        ZLinkElapsedPoint? LastOpenedAt = null
    );

    /// <summary>One claim or renewal request.</summary>
    internal readonly record struct Attempt(long Number, ZLinkElapsedPoint StartedAt);

    /// <summary>A Store time together with the Store it came from.</summary>
    internal sealed record StoreNews(ZLinkStoreId StoreId, DateTimeOffset StoreNow);

    /// <summary>One RouteMesh connection. A reconnected peer has another connection ID.</summary>
    internal readonly record struct PeerConnection(RoutingId Node, ulong ConnectionId);

    /// <summary>What rule 4 still needs from the caller.</summary>
    /// <param name="Number">
    /// Goes out with each probe and comes back with its acknowledgment, so an acknowledgment of a
    /// probe sent before the stall does not count.
    /// </param>
    /// <param name="RenewalNeeded">No renewal has started since the stall.</param>
    /// <param name="Unanswered">The connections that need a probe with a new ID.</param>
    internal sealed record Confirmation(
        long Number,
        bool RenewalNeeded,
        IReadOnlyList<PeerConnection> Unanswered
    );

    private const long NoStoreTime = long.MinValue;

    private readonly TimeProvider _time;
    private readonly ZLinkElapsedClock _clock;
    private readonly TimeSpan _stallLimit;
    private readonly TimeSpan _renewTimeout;
    private readonly TimeSpan _isolationTimeout;
    private readonly bool _hostsObjects;
    private readonly Action _changed;

    private readonly object _gate = new();
    private readonly HashSet<TaskCompletionSource> _decisionWaiters = [];
    private bool _stoppingWaiters;
    private volatile Judgment _judgment = new(IsOpen: false, Term: 0, ValidUntil: null);
    private volatile StoreNews? _directNews;
    private long _confirmedStoreTicks = NoStoreTime;

    // Everything below is guarded by the gate.
    private readonly Dictionary<PeerConnection, StoreNews?> _readyPeers = [];
    private readonly Dictionary<ZLinkLocationOwnerToken, ZLinkElapsedPoint> _endedLeaseTimes = [];
    private long _term;
    private long _openEpoch;
    private long _storeEpoch;
    private long _replacedStoreSequence;
    private ZLinkStoreId? _storeId;
    private ZLinkStoreMembership? _storeMembership;
    private Lease? _lease;
    private long _attempts;

    // Outlives the lease, so a late answer cannot bring back an older one after the newer is lost.
    private long _lastAppliedAttempt;
    private long _attemptsBeforeStoreReplaced;
    private ZLinkElapsedPoint? _lastAttemptAt;
    private bool _otherObjectHosts = true;
    private ZLinkElapsedPoint? _aloneSince;
    private bool _aloneDiscarded;
    private long _confirmations = NoConfirmation;
    private Stall? _stall;

    /// <param name="hostsObjects">
    /// Whether this host can create objects. Rule 3 applies to no other host.
    /// </param>
    /// <param name="changed">
    /// Runs outside the lock after the judgment or the confirmation changed. It carries no value:
    /// read the current one. It runs on the thread of the event or the check.
    /// </param>
    internal ZLinkExecutionRight(
        TimeProvider time,
        TimeSpan renewInterval,
        TimeSpan renewTimeout,
        TimeSpan isolationTimeout,
        bool hostsObjects,
        Action changed
    )
    {
        _time = time;
        _clock = new ZLinkElapsedClock(time);
        _stallLimit = renewInterval + renewTimeout;
        _renewTimeout = renewTimeout;
        _isolationTimeout = isolationTimeout;
        _hostsObjects = hostsObjects;
        _changed = changed;
    }

    /// <summary>
    /// Asked before each new turn of an object, and before the <c>Ready</c> write of an object
    /// that is being created.
    /// </summary>
    /// <param name="term">The term in which the creation of the object started.</param>
    internal ZLinkObjectExecutionStatus Check(long term)
    {
        var judgment = _judgment;
        if (judgment.Term == term && IsDue(judgment))
            judgment = Current;
        if (judgment.Term != term)
            return ZLinkObjectExecutionStatus.OwnershipLost;
        return judgment.IsOpen
            ? ZLinkObjectExecutionStatus.Allowed
            : ZLinkObjectExecutionStatus.Paused;
    }

    internal async ValueTask<ZLinkObjectExecutionStatus> WaitForOpenAsync(
        long term,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            lock (_gate)
                if (_stoppingWaiters)
                    return ZLinkObjectExecutionStatus.OwnershipLost;
            cancellationToken.ThrowIfCancellationRequested();
            var status = Check(term);
            if (status != ZLinkObjectExecutionStatus.Paused)
                return status;

            var waiter = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            lock (_gate)
            {
                if (_stoppingWaiters)
                    return ZLinkObjectExecutionStatus.OwnershipLost;
                _decisionWaiters.Add(waiter);
            }
            try
            {
                if (Check(term) != ZLinkObjectExecutionStatus.Paused)
                    waiter.TrySetResult();
                await waiter.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                lock (_gate)
                    if (_stoppingWaiters)
                        return ZLinkObjectExecutionStatus.OwnershipLost;
                throw;
            }
            finally
            {
                lock (_gate)
                    _decisionWaiters.Remove(waiter);
            }
        }
    }

    internal void StopWaiters()
    {
        TaskCompletionSource[] waiters;
        lock (_gate)
        {
            _stoppingWaiters = true;
            waiters = [.. _decisionWaiters];
            _decisionWaiters.Clear();
        }
        foreach (var waiter in waiters)
            waiter.TrySetCanceled(new CancellationToken(canceled: true));
    }

    internal void StartWaiters()
    {
        lock (_gate)
            _stoppingWaiters = false;
    }

    internal bool ExpiredAtReopening(TimeSpan deadline, TimeProvider clock) =>
        Current is { IsOpen: true, LastOpenedAt: { } opened }
        && ElapsedSinceZero(opened, clock) >= deadline;

    /// <summary>The judgment now, made again if its <see cref="Judgment.ValidUntil"/> passed.</summary>
    internal Judgment Current
    {
        get
        {
            if (IsDue(_judgment))
                Apply(static _ => { });
            return _judgment;
        }
    }

    /// <summary>Latest published judgment, confirmation, and open epoch without notifying.</summary>
    internal (Judgment Judgment, Confirmation? Confirmation, long OpenEpoch) Snapshot()
    {
        lock (_gate)
        {
            var confirmation = _stall is null
                ? null
                : new Confirmation(_stall.Number, !_stall.RenewalStarted, [.. _stall.Unanswered]);
            return (_judgment, confirmation, _openEpoch);
        }
    }

    /// <summary>Present while rule 4 keeps the host closed.</summary>
    internal Confirmation? PendingConfirmation
    {
        get
        {
            _ = Current;
            lock (_gate)
                return _stall is null
                    ? null
                    : new(_stall.Number, !_stall.RenewalStarted, [.. _stall.Unanswered]);
        }
    }

    /// <summary>
    /// The largest time this host received from the Store itself: the content of its
    /// acknowledgments.
    /// </summary>
    internal StoreNews? DirectNews => _directNews;

    /// <summary>True once the confirmed Store time has reached the given Store time.</summary>
    internal bool HasStoreTimeReached(DateTimeOffset storeTime) =>
        Volatile.Read(ref _confirmedStoreTicks) >= storeTime.UtcTicks;

    internal bool HasLiveLease
    {
        get
        {
            _ = Current;
            lock (_gate)
                return LiveLease is not null;
        }
    }

    internal bool HoldsOwnerLease(ZLinkLocationOwnerToken token)
    {
        _ = Current;
        lock (_gate)
            return LiveLease is { } lease && lease.Token == token;
    }

    internal bool TryGetLiveLeaseToken(out ZLinkLocationOwnerToken token)
    {
        _ = Current;
        lock (_gate)
        {
            if (LiveLease is { } lease)
            {
                token = lease.Token;
                return true;
            }
            token = default;
            return false;
        }
    }

    internal long CurrentAttemptNumber
    {
        get
        {
            lock (_gate)
                return _attempts;
        }
    }

    internal long CurrentStoreEpoch
    {
        get
        {
            lock (_gate)
                return _storeEpoch;
        }
    }

    internal ZLinkStoreId? CurrentStoreId
    {
        get
        {
            lock (_gate)
                return _storeId;
        }
    }

    internal TimeSpan RemainingUntil(ZLinkElapsedPoint due) => _clock.Now.Until(due);

    internal TimeSpan ElapsedSinceZero(ZLinkElapsedPoint point, TimeProvider clock) =>
        ReferenceEquals(clock, _time)
            ? _clock.ToElapsedSinceZero(point)
            : clock.GetElapsedTime(0) - (_clock.Now.Monotonic - point.Monotonic);

    internal ZLinkElapsedPoint? GetLeaseEndedAt(ZLinkLocationOwnerToken token)
    {
        _ = Current;
        lock (_gate)
            return _endedLeaseTimes.TryGetValue(token, out var endedAt) ? endedAt : null;
    }

    /// <summary>This host read or created the Store ID it now remembers.</summary>
    internal bool StoreIdentified(
        ZLinkStoreId identified,
        ZLinkStoreMembership? membership = null,
        Attempt? attempt = null
    )
    {
        var accepted = false;
        Apply(_ =>
        {
            if (attempt is { } activeAttempt && IsFromReplacedStore(activeAttempt))
                return;
            if (membership is not null)
            {
                if (membership.Sequence <= _replacedStoreSequence)
                    return;
                if (ReferenceEquals(_storeMembership, membership))
                {
                    accepted = true;
                    return;
                }
                if (_storeMembership is { } current && membership.Sequence < current.Sequence)
                    return;
                if (_storeMembership is not null || (_storeId is { } known && known != identified))
                    ForgetStore();
                _storeId = identified;
                _storeMembership = membership;
                accepted =
                    attempt is not { } checkedAttempt || !IsFromReplacedStore(checkedAttempt);
            }
            else
            {
                if (_storeId is { } known && known != identified)
                    ForgetStore();
                _storeId = identified;
                accepted =
                    attempt is not { } checkedAttempt || !IsFromReplacedStore(checkedAttempt);
            }
            foreach (var news in _readyPeers.Values)
                ConfirmStoreTime(news);
        });
        return accepted;
    }

    /// <summary>The Store was replaced or went back. Every value read from it is dropped.</summary>
    internal void StoreReplaced() => Apply(_ => ForgetStore());

    /// <summary>
    /// Drops the remembered Store at most once for a joined membership. Runs
    /// <paramref name="onReplaced"/> inside the judgment lock so the repository forgets the same
    /// membership before a concurrent attempt can observe the replacement.
    /// </summary>
    internal bool TryStoreReplaced(
        ZLinkStoreMembership? membership,
        Action? onReplaced,
        out long replacedStoreEpoch
    )
    {
        var replaced = false;
        long epoch = 0;
        Apply(_ =>
        {
            if (membership is not null)
            {
                if (membership.Sequence <= _replacedStoreSequence)
                    return;
                if (_storeMembership is not null && !ReferenceEquals(_storeMembership, membership))
                    return;
                _replacedStoreSequence = membership.Sequence;
                ForgetStore(force: true);
            }
            else
            {
                if (
                    _storeMembership is null
                    && _storeId is null
                    && _lease is null
                    && _directNews is null
                    && Volatile.Read(ref _confirmedStoreTicks) == NoStoreTime
                )
                    return;
                ForgetStore(force: true);
            }
            onReplaced?.Invoke();
            replaced = true;
            epoch = _storeEpoch;
        });
        replacedStoreEpoch = epoch;
        return replaced;
    }

    /// <summary>A response of the Store itself, other than the results below.</summary>
    internal void StoreAnswered(StoreNews answer) => Apply(_ => ReceiveDirect(answer));

    /// <summary>
    /// Starts a claim or a renewal. The stall check of rule 4 comes first, because the new start
    /// time replaces the one that shows the stall.
    /// </summary>
    internal Attempt StartAttempt()
    {
        Attempt started = default;
        Apply(now =>
        {
            _lastAttemptAt = now;
            started = new(++_attempts, now);
            if (_stall is { RenewalStarted: false } stall)
                stall.Renewal = started.Number;
            _lease?.PostponeExpiry(now);
        });
        return started;
    }

    /// <summary>The Store granted the lease. The host stays closed until it is published.</summary>
    internal bool LeaseClaimed(
        Attempt attempt,
        ZLinkLocationOwnerToken token,
        DateTimeOffset expiresAt,
        DateTimeOffset storeNow
    )
    {
        var applied = false;
        Apply(now =>
        {
            EndAttempt(attempt);
            if (IsFromReplacedStore(attempt))
                return;
            if (attempt.Number > _lastAppliedAttempt && !Holds(token, out var _))
            {
                LoseLease(now);
                _lease = new Lease(token);
            }
            RenewLease(attempt, expiresAt, storeNow);
            applied = true;
        });
        return applied;
    }

    /// <summary>The Store renewed this lease.</summary>
    internal void LeaseRenewed(
        Attempt attempt,
        ZLinkLocationOwnerToken token,
        DateTimeOffset expiresAt,
        DateTimeOffset storeNow
    ) =>
        Apply(_ =>
        {
            EndAttempt(attempt);
            if (!IsFromReplacedStore(attempt) && Holds(token, out var _))
                RenewLease(attempt, expiresAt, storeNow);
        });

    /// <summary>The attempt ended without an answer that settles the lease.</summary>
    internal void AttemptUnresolved(Attempt attempt) => Apply(_ => EndAttempt(attempt));

    /// <summary>The Store refused the renewal: this host no longer holds the lease.</summary>
    internal void RenewalRefused(Attempt attempt, ZLinkLocationOwnerToken token) =>
        Apply(now =>
        {
            EndAttempt(attempt);
            if (Holds(token, out var _))
                LoseLease(now);
        });

    /// <summary>An exact read showed that the lease is missing or has another token.</summary>
    internal void LeaseLost(ZLinkLocationOwnerToken token) =>
        Apply(now =>
        {
            if (Holds(token, out var _))
                LoseLease(now);
        });

    /// <summary>The Store holds the descriptor that records this lease.</summary>
    internal void DescriptorPublished(ZLinkLocationOwnerToken token) =>
        Apply(_ =>
        {
            if (Holds(token, out var lease))
                lease.Published = true;
        });

    /// <summary>A complete MeshNode descriptor list was read.</summary>
    /// <param name="present">Whether it names another host that can create objects.</param>
    internal void OtherObjectHostsListed(bool present) => Apply(_ => _otherObjectHosts = present);

    /// <summary>
    /// Applies a descriptor listing only if the joined Store and epoch match those captured when
    /// the listing started.
    /// </summary>
    internal void OtherObjectHostsListed(
        bool present,
        long expectedStoreEpoch,
        ZLinkStoreId? expectedStoreId
    ) =>
        Apply(_ =>
        {
            if (_storeEpoch != expectedStoreEpoch || _storeId != expectedStoreId)
                return;
            _otherObjectHosts = present;
        });

    internal void PeerReady(PeerConnection connection) =>
        Apply(_ => _readyPeers.TryAdd(connection, null));

    internal void PeerClosed(PeerConnection connection) =>
        Apply(_ =>
        {
            _readyPeers.Remove(connection);
            _stall?.Unanswered.Remove(connection);
        });

    /// <summary>
    /// A peer acknowledged a probe. Its news and the acknowledgment are one event, so the host
    /// cannot open between them.
    /// </summary>
    /// <param name="confirmation">
    /// The number stored with the acknowledged probe, or <see cref="NoConfirmation"/>.
    /// </param>
    /// <param name="news">What the acknowledgment carried, if anything.</param>
    internal void ProbeAcknowledged(
        PeerConnection connection,
        long confirmation,
        StoreNews? news
    ) =>
        Apply(_ =>
        {
            if (news is not null)
            {
                // A time that has passed stays passed, even if the connection has closed.
                ConfirmStoreTime(news);
                if (_readyPeers.TryGetValue(connection, out var known))
                    _readyPeers[connection] = Latest(news, known);
            }
            if (_stall is { } stall && stall.Number == confirmation)
                stall.Unanswered.Remove(connection);
        });

    /// <summary>
    /// Judges the time that has already passed, applies the event, and judges again. An event thus
    /// cannot hide a deadline that passed before it.
    /// </summary>
    private void Apply(Action<ZLinkElapsedPoint> change)
    {
        bool changed;
        lock (_gate)
        {
            var before = _judgment;
            var confirmationBefore = _stall?.Number;
            var now = _clock.Now;
            Judge(now);
            change(now);
            Judge(now);
            var open = IsOpen();
            var after = new Judgment(
                open,
                _term,
                NextDeadline(),
                open && !before.IsOpen ? now : before.LastOpenedAt
            );
            if (after.IsOpen && !before.IsOpen)
                _openEpoch++;
            _judgment = after;
            changed =
                after.IsOpen != before.IsOpen
                || after.Term != before.Term
                || _stall?.Number != confirmationBefore
                || IsSooner(after.ValidUntil, before.ValidUntil);
        }
        if (changed)
        {
            TaskCompletionSource[] waiters;
            lock (_gate)
            {
                waiters = [.. _decisionWaiters];
                _decisionWaiters.Clear();
            }
            foreach (var waiter in waiters)
                waiter.TrySetResult();
            _changed();
        }
    }

    private bool IsDue(Judgment judgment) =>
        judgment.ValidUntil is { } due && _clock.Now.HasReached(due);

    private static bool IsSooner(ZLinkElapsedPoint? after, ZLinkElapsedPoint? before) =>
        after is { } next && (before is not { } previous || next.IsBefore(previous));

    /// <summary>Rule 1 acts on its events. The rules here depend on the Store time and the clock.</summary>
    private void Judge(ZLinkElapsedPoint now)
    {
        JudgeExpiry(now);
        JudgeAlone(now);
        JudgeStall(now);
    }

    private void JudgeExpiry(ZLinkElapsedPoint now)
    {
        if (LiveLease is not { } lease || !HasStoreTimeReached(lease.KnownExpiry(_renewTimeout)))
            return;
        lease.Expired = true;
        RecordLeaseEnded(lease.Token, now);
        _term++;
    }

    private void JudgeAlone(ZLinkElapsedPoint now)
    {
        if (LeaseHeldAlone is not { } lease)
        {
            _aloneSince = null;
        }
        else if (_aloneSince is not { } since)
        {
            if (lease.RenewedFrom.Until(now) < _isolationTimeout)
                return;
            _aloneSince = now;
            _aloneDiscarded = false;
        }
        else if (!_aloneDiscarded && since.Until(now) >= AloneDiscardDelay)
        {
            _aloneDiscarded = true;
            _term++;
        }
    }

    private void JudgeStall(ZLinkElapsedPoint now)
    {
        if (
            _stall is { } confirming
            && (confirming.IsConfirmed || confirming.ClosedAt.Until(now) >= StallConfirmationLimit)
        )
            _stall = null;
        if (StallReference is not { } reference || reference.Until(now) <= _stallLimit)
            return;
        // A second stall during the confirmation needs new answers but keeps the first close time.
        _stall = new Stall(++_confirmations, _stall?.ClosedAt ?? now, now, Companions());
    }

    /// <summary>
    /// A stall that is already being confirmed counts again only from the time it was noticed.
    /// </summary>
    private ZLinkElapsedPoint? StallReference =>
        _stall is { RenewalStarted: false } stall ? stall.NoticedAt : _lastAttemptAt;

    private Lease? LiveLease => _lease is { Expired: false } lease ? lease : null;

    /// <summary>The live lease that rule 3 watches, or null if the rule does not apply now.</summary>
    private Lease? LeaseHeldAlone =>
        _hostsObjects && _otherObjectHosts && !_readyPeers.Values.Any(IsFromThisStore)
            ? LiveLease
            : null;

    /// <summary>Ready peers whose current connection has given news of the Store this host uses.</summary>
    private HashSet<PeerConnection> Companions() =>
        [.. _readyPeers.Where(peer => IsFromThisStore(peer.Value)).Select(peer => peer.Key)];

    private bool IsFromThisStore([NotNullWhen(true)] StoreNews? news) =>
        news is not null && news.StoreId == _storeId;

    private bool IsOpen() =>
        _stall is null && _aloneSince is null && LiveLease is { Published: true };

    private ZLinkElapsedPoint? NextDeadline()
    {
        ZLinkElapsedPoint? next = null;
        if (_stall is { } stall)
            Consider(stall.ClosedAt.Plus(StallConfirmationLimit));
        if (StallReference is { } reference)
            Consider(reference.Plus(_stallLimit + TimeSpan.FromTicks(1)));
        if (_aloneSince is { } since)
        {
            if (!_aloneDiscarded)
                Consider(since.Plus(AloneDiscardDelay));
        }
        else if (LeaseHeldAlone is { } lease)
            Consider(lease.RenewedFrom.Plus(_isolationTimeout));
        return next;

        void Consider(ZLinkElapsedPoint due) => next = next?.EarlierOf(due) ?? due;
    }

    private bool Holds(ZLinkLocationOwnerToken token, [NotNullWhen(true)] out Lease? lease)
    {
        lease = _lease?.Token == token ? _lease : null;
        return lease is not null;
    }

    private bool IsFromReplacedStore(Attempt attempt) =>
        attempt.Number <= _attemptsBeforeStoreReplaced;

    private void RenewLease(Attempt attempt, DateTimeOffset expiresAt, DateTimeOffset storeNow)
    {
        if (_storeId is { } storeId)
            ReceiveDirect(new(storeId, storeNow));
        if (_lease is not { } lease || attempt.Number <= _lastAppliedAttempt)
            return;
        _lastAppliedAttempt = attempt.Number;
        lease.RenewedFrom = attempt.StartedAt;
        lease.ExpiresAt = expiresAt;
        lease.Expired = false;
        lease.UnresolvedFrom = null;
        if (attempt.Number < _attempts && _lastAttemptAt is { } newerAttemptAt)
            lease.PostponeExpiry(newerAttemptAt);
        _aloneSince = null;
    }

    private void EndAttempt(Attempt attempt)
    {
        if (_stall is { RenewalStarted: true } stall && attempt.Number >= stall.Renewal)
            stall.RenewalEnded = true;
    }

    /// <summary>An expired lease has already discarded its objects.</summary>
    private void LoseLease(ZLinkElapsedPoint now)
    {
        if (LiveLease is not null)
            _term++;
        if (_lease is { } ended)
            RecordLeaseEnded(ended.Token, now);
        _lease = null;
    }

    private void RecordLeaseEnded(ZLinkLocationOwnerToken token, ZLinkElapsedPoint now)
    {
        if (_endedLeaseTimes.Count >= 1024)
            _endedLeaseTimes.Clear();
        _endedLeaseTimes.TryAdd(token, now);
    }

    private void ForgetStore(bool force = false)
    {
        if (
            !force
            && _storeMembership is null
            && _storeId is null
            && _lease is null
            && _directNews is null
            && Volatile.Read(ref _confirmedStoreTicks) == NoStoreTime
        )
            return;
        if (_storeMembership is { } active)
            _replacedStoreSequence = Math.Max(_replacedStoreSequence, active.Sequence);
        if (_lease is { } ended)
            RecordLeaseEnded(ended.Token, _clock.Now);
        _term++;
        _storeEpoch++;
        _lease = null;
        _storeId = null;
        _storeMembership = null;
        _directNews = null;
        Volatile.Write(ref _confirmedStoreTicks, NoStoreTime);
        _attemptsBeforeStoreReplaced = _attempts;
        _otherObjectHosts = true;
        foreach (var connection in _readyPeers.Keys.ToArray())
            _readyPeers[connection] = null;
    }

    private void ReceiveDirect(StoreNews answer)
    {
        if (!IsFromThisStore(answer))
            return;
        _directNews = Latest(answer, _directNews);
        ConfirmStoreTime(answer);
    }

    private void ConfirmStoreTime(StoreNews? news)
    {
        if (IsFromThisStore(news) && !HasStoreTimeReached(news.StoreNow))
            Volatile.Write(ref _confirmedStoreTicks, news.StoreNow.UtcTicks);
    }

    /// <summary>News of another Store replaces what the peer said before.</summary>
    private static StoreNews Latest(StoreNews received, StoreNews? known) =>
        known is not null && known.StoreId == received.StoreId && known.StoreNow > received.StoreNow
            ? known
            : received;

    private sealed class Lease(ZLinkLocationOwnerToken token)
    {
        internal ZLinkLocationOwnerToken Token { get; } = token;
        internal ZLinkElapsedPoint RenewedFrom { get; set; }
        internal DateTimeOffset ExpiresAt { get; set; }
        internal ZLinkElapsedPoint? UnresolvedFrom { get; set; }
        internal bool Expired { get; set; }
        internal bool Published { get; set; }

        internal void PostponeExpiry(ZLinkElapsedPoint attemptAt)
        {
            if (RenewedFrom.Until(attemptAt) <= UnresolvedRenewalWindow)
                UnresolvedFrom = attemptAt;
        }

        internal DateTimeOffset KnownExpiry(TimeSpan renewTimeout) =>
            UnresolvedFrom is { } unresolved
                ? ExpiresAt + RenewedFrom.Until(unresolved) + renewTimeout
                : ExpiresAt;
    }

    private sealed class Stall(
        long number,
        ZLinkElapsedPoint closedAt,
        ZLinkElapsedPoint noticedAt,
        HashSet<PeerConnection> unanswered
    )
    {
        internal long Number { get; } = number;
        internal ZLinkElapsedPoint ClosedAt { get; } = closedAt;
        internal ZLinkElapsedPoint NoticedAt { get; } = noticedAt;
        internal HashSet<PeerConnection> Unanswered { get; } = unanswered;

        /// <summary>The first attempt since the stall was noticed, or zero.</summary>
        internal long Renewal { get; set; }
        internal bool RenewalEnded { get; set; }
        internal bool RenewalStarted => Renewal != 0;
        internal bool IsConfirmed => RenewalEnded && Unanswered.Count == 0;
    }
}
