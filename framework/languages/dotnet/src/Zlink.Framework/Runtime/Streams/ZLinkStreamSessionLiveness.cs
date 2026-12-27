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
        private readonly Dictionary<
            ZLinkStreamSessionRuntime.LivenessTimer,
            ExpiryConfirmation
        > _expiryConfirmations = [];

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
                    return _expiryConfirmations.Count != 0;
            }
        }

        internal void MarkExpiryDue(
            ZLinkStreamSessionRuntime.LivenessTimer timer,
            long deadline,
            int activeConnectionCount
        )
        {
            lock (_expiryGate)
            {
                _expiryConfirmations.TryAdd(
                    timer,
                    new ExpiryConfirmation(
                        deadline,
                        (long)activeConnectionCount * ZLinkReceiveBatchBudget.MaximumRecords
                    )
                );
            }
        }

        internal bool RecordReceiveAttempt(long startedAt, bool receivedFrame)
        {
            var becameConfirmed = false;
            lock (_expiryGate)
            {
                foreach (var confirmation in _expiryConfirmations.Values)
                {
                    if (confirmation.Confirmed || startedAt < confirmation.Deadline)
                        continue;
                    if (
                        !receivedFrame
                        || ++confirmation.FramesRead >= confirmation.FrameLimit
                    )
                    {
                        confirmation.Confirmed = true;
                        becameConfirmed = true;
                    }
                }
            }
            if (becameConfirmed)
                Wake();
            return becameConfirmed;
        }

        internal bool IsExpiryConfirmed(ZLinkStreamSessionRuntime.LivenessTimer timer)
        {
            lock (_expiryGate)
                return _expiryConfirmations.TryGetValue(timer, out var confirmation)
                    && confirmation.Confirmed;
        }

        internal void ClearExpiryConfirmation(ZLinkStreamSessionRuntime.LivenessTimer timer)
        {
            lock (_expiryGate)
                _expiryConfirmations.Remove(timer);
        }

        internal void ClearExpiryConfirmations()
        {
            lock (_expiryGate)
                _expiryConfirmations.Clear();
        }

        private sealed class ExpiryConfirmation(long deadline, long frameLimit)
        {
            internal long Deadline { get; } = deadline;
            internal long FrameLimit { get; } = frameLimit;
            internal long FramesRead { get; set; }
            internal bool Confirmed { get; set; }
        }

        internal long PermitResumedAt => Volatile.Read(ref _permitResumedAt);

        internal bool IsWaitingForPermit => PermitResumedAt == WaitingForPermit;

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
        bool confirmExpiry = true
    )
    {
        var now = timestamp ?? _time.GetTimestamp();
        var established = connectedAt ?? _createdAt;
        var heartbeatTimeout = InboundRemaining(
            Math.Max(Volatile.Read(ref _lastInbound), established),
            _options.HeartbeatTimeout,
            now,
            confirmExpiry
        );
        if (heartbeatTimeout <= TimeSpan.Zero)
            return (ZLinkStreamLivenessDecision.HeartbeatTimeout, Timeout.InfiniteTimeSpan);

        var idleTimeout = InboundRemaining(
            Volatile.Read(ref _lastApplicationInbound),
            _options.IdleTimeout,
            now,
            confirmExpiry
        );
        if (idleTimeout <= TimeSpan.Zero)
            return (ZLinkStreamLivenessDecision.IdleTimeout, Timeout.InfiniteTimeSpan);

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
        return (
            decision,
            TimeSpan.FromTicks(
                Math.Min(
                    (interval - sinceLastPhase).Ticks,
                    Math.Min(heartbeatTimeout.Ticks, idleTimeout.Ticks)
                )
            )
        );
    }

    internal bool ExpiryDeadlineIsNext(long connectedAt, long timestamp)
    {
        if (_reader?.PermitResumedAt == WaitingForPermit)
            return false;

        var now = timestamp;
        var established = connectedAt;
        var heartbeatTimeout = InboundRemaining(
            Math.Max(Volatile.Read(ref _lastInbound), established),
            _options.HeartbeatTimeout,
            now,
            confirmExpiry: true
        );
        var idleTimeout = InboundRemaining(
            Volatile.Read(ref _lastApplicationInbound),
            _options.IdleTimeout,
            now,
            confirmExpiry: true
        );
        var expiryRemaining = heartbeatTimeout <= idleTimeout ? heartbeatTimeout : idleTimeout;
        if (expiryRemaining == TimeSpan.MaxValue)
            return false;

        var age = _time.GetElapsedTime(established, now);
        var interval = _options.HeartbeatInterval;
        var sinceLastPhase = age - _lastHeartbeatPhase;
        if (sinceLastPhase >= interval)
            sinceLastPhase = TimeSpan.FromTicks(sinceLastPhase.Ticks % interval.Ticks);
        var heartbeatRemaining = interval - sinceLastPhase;
        return expiryRemaining <= heartbeatRemaining;
    }

    internal long ExpiryDeadlineTimestamp(long connectedAt, long timestamp) =>
        Math.Min(
            InboundDeadlineTimestamp(
            Math.Max(Volatile.Read(ref _lastInbound), connectedAt),
            _options.HeartbeatTimeout,
                timestamp,
                confirmExpiry: true
            ),
            InboundDeadlineTimestamp(
            Volatile.Read(ref _lastApplicationInbound),
            _options.IdleTimeout,
                timestamp,
                confirmExpiry: true
            )
        );

    private TimeSpan InboundRemaining(
        long lastActivity,
        TimeSpan timeout,
        long now,
        bool confirmExpiry
    )
    {
        var deadline = InboundDeadlineTimestamp(lastActivity, timeout, now, confirmExpiry);
        return deadline == long.MaxValue ? TimeSpan.MaxValue : _time.GetElapsedTime(now, deadline);
    }

    private long InboundDeadlineTimestamp(
        long lastActivity,
        TimeSpan timeout,
        long now,
        bool confirmExpiry
    )
    {
        var resumedAt = _reader?.PermitResumedAt ?? long.MinValue;
        if (!confirmExpiry || timeout <= TimeSpan.Zero || resumedAt == WaitingForPermit)
            return long.MaxValue;

        var baseline = Math.Min(now, Math.Max(lastActivity, resumedAt));
        var delta = Math.Ceiling(timeout.TotalSeconds * _time.TimestampFrequency);
        return delta >= long.MaxValue || baseline > long.MaxValue - (long)delta
            ? long.MaxValue
            : baseline + (long)delta;
    }

}
