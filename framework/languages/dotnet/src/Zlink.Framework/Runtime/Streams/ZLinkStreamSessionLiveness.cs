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
        private long _emptyAt = long.MinValue;
        private int _connections;
        private bool _stopped;

        // Only the suffix since the last empty read can affect a delayed notification.
        private readonly List<(
            long At,
            long StartFrames,
            int StartConnections,
            long Frames,
            int Connections
        )> _history = [];
        private int _first;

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
                _connections = count;
                Snapshot(time.GetTimestamp());
            }
        }

        private void Snapshot(long at, bool frame = false)
        {
            if (_history.Count > _first && _history[^1].At == at)
            {
                var last = _history[^1];
                if (last.StartFrames == last.Frames)
                    last.StartConnections = _connections;
                last.Frames = _frames;
                last.Connections = _connections;
                _history[^1] = last;
            }
            else
            {
                var startFrames = _frames - (frame ? 1 : 0);
                _history.Add((at, startFrames, _connections, _frames, _connections));
            }

            // Retire a prefix only once every deadline in it has exhausted its own budget.
            while (
                _first < _history.Count && _frames >= Math.Max(StartTarget(_first), Target(_first))
            )
                _first++;
            if (_first > 1024 && _first * 2 >= _history.Count)
            {
                _history.RemoveRange(0, _first);
                _first = 0;
            }
        }

        private long StartTarget(int index)
        {
            var point = _history[index];
            return point.StartFrames
                + (long)point.StartConnections * ZLinkReceiveBatchBudget.MaximumRecords;
        }

        private long Target(int index)
        {
            var point = _history[index];
            return point.Frames + (long)point.Connections * ZLinkReceiveBatchBudget.MaximumRecords;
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
                var low = _first;
                var high = _history.Count;
                while (low < high)
                {
                    var mid = low + (high - low) / 2;
                    if (_history[mid].At < deadline)
                        low = mid + 1;
                    else
                        high = mid;
                }
                var target = low > _first ? Target(low - 1) : 0;
                if (low < _history.Count && _history[low].At == deadline)
                    target = StartTarget(low);
                if (target <= _frames)
                    return true;
                timer.PendingDeadline = deadline;
                timer.Target = (target, ++_nextId);
                _targets.Add(timer.Target);
                _pending.Add(timer.Target.Id, timer);
                return false;
            }
        }

        internal bool RecordReceiveAttempt(long startedAt, bool receivedFrame)
        {
            lock (_expiryGate)
            {
                if (_stopped)
                    return false;
                if (receivedFrame)
                {
                    ++_frames;
                    Snapshot(time.GetTimestamp(), true);
                }
                else
                {
                    _emptyAt = startedAt;
                    // Keep the connection count at read start and any changes during the read.
                    while (_first + 1 < _history.Count && _history[_first + 1].At <= startedAt)
                        _first++;
                    _history.RemoveRange(0, _first);
                    _first = 0;
                    Snapshot(time.GetTimestamp());
                }

                // Check absolute deadlines even when the timer callback has not run.
                var observedAt = receivedFrame ? _history[^1].At : startedAt;
                var readyBefore = _ready.Count;
                while (_scheduled.Count > 0 && _scheduled.Min.Deadline <= observedAt)
                {
                    var due = _pending[_scheduled.Min.Id];
                    Cancel(due);
                    _ready.Enqueue(due);
                }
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
                    _pending.Remove(timer.ScheduleKey.Id);
                    timer.ScheduleKey = default;
                }
                if (timer.PendingDeadline is null)
                    return;
                _targets.Remove(timer.Target);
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
                foreach (var deferred in _deferred)
                    deferred.DeferredNode = null;
                _deferred.Clear();
                _ready.Clear();
                _history.Clear();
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
