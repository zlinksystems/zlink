using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.Runtime.Streams;

internal enum ZLinkStreamLivenessDecision
{
    None,
    SendHeartbeat,
    IdleTimeout,
    HeartbeatTimeout,
}

internal sealed class ZLinkStreamSessionLiveness
{
    internal sealed class Reader(TimeProvider time, Action wakePoller)
    {
        // PACKET ingress identifies the peer only after a permit and a complete read.
        private long _permitResumedAt = long.MinValue;
        private int _wakeRequested;
        private readonly object _expiryGate = new();
        private readonly SortedSet<(long Target, long Id)> _targets = [];
        private readonly SortedSet<(long Deadline, long Id)> _scheduled = [];
        private readonly Dictionary<long, ZLinkStreamSessionRuntime.LivenessTimer> _pending = [];
        private readonly LinkedList<ZLinkStreamSessionRuntime.LivenessTimer> _deferred = [];
        private readonly Queue<ZLinkStreamSessionRuntime.LivenessTimer> _ready = [];
        private long _nextId;
        private long _frames;
        private long _lastFrameAt = long.MinValue;
        private long _emptyAt = long.MinValue;
        private int _connections;
        private bool _stopped;

        // Keep one batch for late registration. Scheduled deadlines capture their
        // frame limit on the timer before this batch can be overwritten.
        private readonly (long At, long Start, long End)[] _history = new (long, long, long)[
            ZLinkReceiveBatchBudget.MaximumRecords
        ];
        private long _written;
        private long _evictedLimit;
        private long _nextDeadline = long.MaxValue;
        private long _nextTarget = long.MaxValue;

        internal int HistoryCapacity => _history.Length;

        internal bool WakeRequested => Volatile.Read(ref _wakeRequested) != 0;

        internal void Wake()
        {
            if (Interlocked.Exchange(ref _wakeRequested, 1) == 0)
                wakePoller();
        }

        internal bool TakeWake() => Interlocked.Exchange(ref _wakeRequested, 0) != 0;

        internal bool HasPendingExpiry
        {
            get
            {
                lock (_expiryGate)
                    return _targets.Count != 0 && PermitResumedAt != WaitingForPermit;
            }
        }

        internal void ConnectionsChanged(int count)
        {
            lock (_expiryGate)
            {
                if (_stopped)
                    return;
                var now = time.GetTimestamp();
                var wake = _nextDeadline < now && ReleaseDeadlines(now - 1);
                _connections = count;
                Snapshot(now);
                if (!wake)
                    return;
            }
            Wake();
        }

        private long FrameLimit =>
            _frames + (long)_connections * ZLinkReceiveBatchBudget.MaximumRecords;

        private void Snapshot(long at)
        {
            if (_written > 0 && _history[(_written - 1) % _history.Length].At == at)
            {
                ref var point = ref _history[(_written - 1) % _history.Length];
                if (_lastFrameAt != at)
                    point.Start = FrameLimit;
                point.End = FrameLimit;
            }
            else
            {
                ref var slot = ref _history[_written++ % _history.Length];
                // An unscheduled deadline can precede the retained batch. Preserve
                // the largest possible limit even if connections have since left.
                _evictedLimit = Math.Max(_evictedLimit, Math.Max(slot.Start, slot.End));
                slot = (at, FrameLimit, FrameLimit);
            }
        }

        private long LimitAt(long deadline)
        {
            for (var i = 1; i <= Math.Min(_written, _history.Length); i++)
            {
                var point = _history[(_written - i) % _history.Length];
                if (point.At <= deadline)
                    return point.At == deadline ? point.Start : point.End;
            }
            return _evictedLimit;
        }

        internal void Schedule(ZLinkStreamSessionRuntime.LivenessTimer timer, long deadline)
        {
            lock (_expiryGate)
            {
                Cancel(timer);
                if (_stopped || deadline == long.MaxValue)
                    return;
                timer.ScheduleKey = (deadline, ++_nextId);
                _scheduled.Add(timer.ScheduleKey);
                _nextDeadline = Math.Min(_nextDeadline, deadline);
                _pending.Add(timer.ScheduleKey.Id, timer);
            }
        }

        internal bool Confirm(ZLinkStreamSessionRuntime.LivenessTimer timer, long deadline)
        {
            lock (_expiryGate)
            {
                if (_stopped)
                    return false;
                if (timer.PendingDeadline == deadline)
                    return false;
                Cancel(timer);
                if (_emptyAt >= deadline)
                    return true;

                // Frames completed exactly at the deadline count. Connection changes at
                // the deadline take effect before that timestamp's first frame.
                var target =
                    timer.ObservedExpiry is { } observed && observed.Deadline == deadline
                        ? observed.Target
                        : LimitAt(deadline);
                if (target <= _frames)
                    return true;
                timer.PendingDeadline = deadline;
                timer.Target = (target, ++_nextId);
                _targets.Add(timer.Target);
                _nextTarget = Math.Min(_nextTarget, target);
                _pending.Add(timer.Target.Id, timer);
                return false;
            }
        }

        private bool ReleaseDeadlines(long observedAt)
        {
            var before = _ready.Count;
            while (_scheduled.Count > 0 && _scheduled.Min.Deadline <= observedAt)
            {
                var due = _pending[_scheduled.Min.Id];
                var deadline = due.ScheduleKey.Deadline;
                Cancel(due);
                due.ObservedExpiry = (deadline, LimitAt(deadline));
                _ready.Enqueue(due);
            }
            return _ready.Count != before;
        }

        internal bool RecordReceiveAttempt(long startedAt, bool receivedFrame)
        {
            lock (_expiryGate)
            {
                if (_stopped)
                    return false;
                var observedAt = receivedFrame ? time.GetTimestamp() : startedAt;
                var readyBefore = _ready.Count;
                if (_nextDeadline <= observedAt)
                    ReleaseDeadlines(observedAt);
                if (receivedFrame)
                {
                    Snapshot(observedAt);
                    _lastFrameAt = observedAt;
                    ++_frames;
                    _history[(_written - 1) % _history.Length].End = FrameLimit;
                    if (_ready.Count == readyBefore && _frames < _nextTarget)
                        return false;
                }
                else
                    _emptyAt = startedAt;

                while (_targets.Count > 0 && (!receivedFrame || _targets.Min.Target <= _frames))
                {
                    var timer = _pending[_targets.Min.Id];
                    Cancel(timer);
                    _ready.Enqueue(timer);
                }
                if (_ready.Count == readyBefore)
                    return false;
            }
            Wake();
            return true;
        }

        internal void Defer(ZLinkStreamSessionRuntime.LivenessTimer timer)
        {
            lock (_expiryGate)
            {
                Cancel(timer);
                if (!_stopped)
                    timer.DeferredNode = _deferred.AddLast(timer);
            }
        }

        internal void Collect(HashSet<ZLinkStreamSessionRuntime.LivenessTimer> due, bool resumed)
        {
            lock (_expiryGate)
            {
                while (_ready.TryDequeue(out var timer))
                    due.Add(timer);
                if (resumed)
                {
                    foreach (var deferred in _deferred)
                    {
                        deferred.DeferredNode = null;
                        due.Add(deferred);
                    }
                    _deferred.Clear();
                    foreach (var target in _targets)
                    {
                        var pending = _pending[target.Id];
                        pending.PendingDeadline = null;
                        _pending.Remove(target.Id);
                        due.Add(pending);
                    }
                    _targets.Clear();
                    _nextTarget = long.MaxValue;
                }
            }
        }

        internal void Cancel(ZLinkStreamSessionRuntime.LivenessTimer timer)
        {
            lock (_expiryGate)
            {
                if (timer.DeferredNode is { } node)
                {
                    _deferred.Remove(node);
                    timer.DeferredNode = null;
                }
                if (timer.ScheduleKey.Id != 0)
                {
                    _scheduled.Remove(timer.ScheduleKey);
                    _nextDeadline = _scheduled.Count == 0 ? long.MaxValue : _scheduled.Min.Deadline;
                    _pending.Remove(timer.ScheduleKey.Id);
                    timer.ScheduleKey = default;
                }
                if (timer.PendingDeadline is null)
                    return;
                _targets.Remove(timer.Target);
                _nextTarget = _targets.Count == 0 ? long.MaxValue : _targets.Min.Target;
                _pending.Remove(timer.Target.Id);
                timer.PendingDeadline = null;
            }
        }

        internal void Stop()
        {
            lock (_expiryGate)
            {
                _stopped = true;
                _scheduled.Clear();
                _pending.Clear();
                _targets.Clear();
                _nextDeadline = long.MaxValue;
                _nextTarget = long.MaxValue;
                foreach (var deferred in _deferred)
                    deferred.DeferredNode = null;
                _deferred.Clear();
                _ready.Clear();
                _written = 0;
            }
        }

        internal long PermitResumedAt => Volatile.Read(ref _permitResumedAt);

        internal async ValueTask<ZLinkApplicationJobQueueReservation> WaitForPermitAsync(
            ValueTask<ZLinkApplicationJobQueueReservation> permit
        )
        {
            var resumedAt = _permitResumedAt;
            Volatile.Write(ref _permitResumedAt, WaitingForPermit);
            try
            {
                var reservation = await permit.ConfigureAwait(false);
                resumedAt = time.GetTimestamp();
                return reservation;
            }
            finally
            {
                Volatile.Write(ref _permitResumedAt, resumedAt);
            }
        }
    }

    private const long WaitingForPermit = long.MaxValue;
    private readonly ZLinkStreamNodeRegistration _options;
    private readonly Reader? _reader;

    private readonly TimeProvider _time;
    private long _lastApplicationInbound;
    private readonly long _createdAt;
    private TimeSpan _lastHeartbeatPhase;
    private long _lastInbound = long.MinValue;

    public ZLinkStreamSessionLiveness(
        TimeProvider? timeProvider = null,
        ZLinkStreamNodeRegistration? options = null,
        Reader? reader = null
    )
    {
        _options = options ?? new ZLinkStreamNodeRegistration { StreamNodeName = string.Empty };
        _reader = reader;
        _time = timeProvider ?? TimeProvider.System;
        _createdAt = _time.GetTimestamp();
        _lastApplicationInbound = _createdAt;
    }

    internal void Cancel(ZLinkStreamSessionRuntime.LivenessTimer timer) => _reader?.Cancel(timer);

    public void RecordApplicationInbound()
    {
        Interlocked.Exchange(ref _lastApplicationInbound, _time.GetTimestamp());
    }

    public void RecordInbound()
    {
        var timestamp = _time.GetTimestamp();
        var lastInbound = Volatile.Read(ref _lastInbound);
        while (timestamp > lastInbound)
        {
            var observed = Interlocked.CompareExchange(ref _lastInbound, timestamp, lastInbound);
            if (observed == lastInbound)
                return;
            lastInbound = observed;
        }
    }

    public (ZLinkStreamLivenessDecision Decision, TimeSpan Delay) Evaluate(
        long? connectedAt = null,
        long? timestamp = null,
        bool confirmExpiry = true,
        ZLinkStreamSessionRuntime.LivenessTimer? timer = null
    )
    {
        var now = timestamp ?? _time.GetTimestamp();
        var established = connectedAt ?? _createdAt;
        var resumedAt = _reader?.PermitResumedAt ?? long.MinValue;
        long Deadline(long activity, TimeSpan timeout)
        {
            if (timeout <= TimeSpan.Zero || resumedAt == WaitingForPermit)
                return long.MaxValue;
            var baseline = Math.Max(activity, resumedAt);
            var ticks = Math.Ceiling(timeout.TotalSeconds * _time.TimestampFrequency);
            return ticks >= long.MaxValue || baseline > long.MaxValue - (long)ticks
                ? long.MaxValue
                : baseline + (long)ticks;
        }

        var heartbeat = Deadline(
            Math.Max(Volatile.Read(ref _lastInbound), established),
            _options.HeartbeatTimeout
        );
        var idle = Deadline(Volatile.Read(ref _lastApplicationInbound), _options.IdleTimeout);
        var expiry = Math.Min(heartbeat, idle);
        var remaining = TimeSpan.MaxValue;
        if (resumedAt == WaitingForPermit && timer is not null)
            _reader!.Defer(timer);
        else if (expiry > now || expiry == long.MaxValue)
        {
            if (timer is not null)
                _reader!.Schedule(timer, expiry);
            if (expiry != long.MaxValue)
                remaining = _time.GetElapsedTime(now, expiry);
        }
        else if (confirmExpiry && (timer is null || _reader!.Confirm(timer, expiry)))
        {
            return (
                heartbeat <= now
                    ? ZLinkStreamLivenessDecision.HeartbeatTimeout
                    : ZLinkStreamLivenessDecision.IdleTimeout,
                Timeout.InfiniteTimeSpan
            );
        }

        var age = _time.GetElapsedTime(established, now);
        var interval = _options.HeartbeatInterval;
        var sinceLastPhase = age - _lastHeartbeatPhase;
        var decision = ZLinkStreamLivenessDecision.None;
        if (sinceLastPhase >= interval)
        {
            sinceLastPhase = TimeSpan.FromTicks(sinceLastPhase.Ticks % interval.Ticks);
            _lastHeartbeatPhase = age - sinceLastPhase;
            decision = ZLinkStreamLivenessDecision.SendHeartbeat;
        }
        var ping = interval - sinceLastPhase;
        return (decision, remaining <= ping ? remaining : ping);
    }
}
