using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Runtime.Service;

internal sealed class ZLinkServiceLiveness
{
    internal static readonly TimeSpan ProbeInterval = TimeSpan.FromSeconds(5);
    internal static readonly TimeSpan PeerTimeout = TimeSpan.FromSeconds(15);

    private ulong _nextProbeId;
    private ulong _outstandingProbeId;
    private long _outstandingConfirmation;
    private long _sentConfirmation;
    private long _nextProbeTimestamp;
    private long _deadlineTimestamp;
    private readonly TimeProvider _time;

    // The peer's deadline runs on this clock, which stands still while the node waits
    // for a receive permit. The probes run on.
    private readonly ZLinkReceiveClock? _receiveClock;

    internal ZLinkServiceLiveness(
        long admittedTimestamp,
        TimeProvider? time = null,
        ZLinkReceiveClock? receiveClock = null
    )
    {
        _time = time ?? TimeProvider.System;
        _receiveClock = receiveClock;
        _nextProbeTimestamp = admittedTimestamp;
        _deadlineTimestamp = Add(ReceiveTime(admittedTimestamp), PeerTimeout);
    }

    internal ulong OutstandingProbeId => _outstandingProbeId;
    internal long DeadlineTimestamp => Volatile.Read(ref _deadlineTimestamp);

    internal TimeSpan TimeUntilNextActivity(long timestamp)
    {
        var probe = Until(_nextProbeTimestamp, timestamp);
        var deadline = TimeUntilDeadline(timestamp);
        return probe < deadline ? probe : deadline;
    }

    /// <summary><see cref="TimeSpan.MaxValue"/> while the deadline stands still.</summary>
    internal TimeSpan TimeUntilDeadline(long timestamp) =>
        _receiveClock is { IsStopped: true }
            ? TimeSpan.MaxValue
            : Until(Volatile.Read(ref _deadlineTimestamp), ReceiveTime(timestamp));

    internal bool TryGetProbe(long timestamp, out ulong probeId) =>
        TryGetProbe(timestamp, ZLinkExecutionRight.NoConfirmation, out probeId);

    // Transport liveness §3: a new stall confirmation discards the waiting probe ID
    // and immediately issues a new one tagged with the confirmation number.
    internal bool TryGetProbe(long timestamp, long confirmation, out ulong probeId)
    {
        if (
            confirmation != ZLinkExecutionRight.NoConfirmation
            && confirmation != _sentConfirmation
        )
        {
            _nextProbeTimestamp = Add(timestamp, ProbeInterval);
            _nextProbeId++;
            if (_nextProbeId == 0)
                throw new InvalidOperationException("The liveness probe id space was exhausted.");
            _outstandingProbeId = _nextProbeId;
            _outstandingConfirmation = confirmation;
            _sentConfirmation = confirmation;
            probeId = _outstandingProbeId;
            return true;
        }

        if (timestamp < _nextProbeTimestamp)
        {
            probeId = 0;
            return false;
        }

        _nextProbeTimestamp = Add(timestamp, ProbeInterval);
        if (_outstandingProbeId == 0)
        {
            _nextProbeId++;
            if (_nextProbeId == 0)
                throw new InvalidOperationException("The liveness probe id space was exhausted.");
            _outstandingProbeId = _nextProbeId;
            _outstandingConfirmation = ZLinkExecutionRight.NoConfirmation;
        }

        probeId = _outstandingProbeId;
        return true;
    }

    internal bool Acknowledge(ulong probeId, long timestamp) =>
        Acknowledge(probeId, timestamp, out _);

    internal bool Acknowledge(ulong probeId, long timestamp, out long confirmation)
    {
        RecordReceived(timestamp);
        if (probeId == 0 || probeId != _outstandingProbeId)
        {
            confirmation = ZLinkExecutionRight.NoConfirmation;
            return false;
        }

        confirmation = _outstandingConfirmation;
        _outstandingProbeId = 0;
        _outstandingConfirmation = ZLinkExecutionRight.NoConfirmation;
        return true;
    }

    internal void RecordReceived(long timestamp)
    {
        var deadline = Add(ReceiveTime(timestamp), PeerTimeout);
        var previous = Volatile.Read(ref _deadlineTimestamp);
        while (deadline > previous)
        {
            var observed = Interlocked.CompareExchange(ref _deadlineTimestamp, deadline, previous);
            if (observed == previous)
                return;
            previous = observed;
        }
    }

    internal void RecordReceived() => RecordReceived(_time.GetTimestamp());

    internal bool IsExpired(long timestamp) =>
        ReceiveTime(timestamp) >= Volatile.Read(ref _deadlineTimestamp);

    private long ReceiveTime(long timestamp) => _receiveClock?.At(timestamp) ?? timestamp;

    private TimeSpan Until(long due, long timestamp) =>
        due <= timestamp
            ? TimeSpan.Zero
            : TimeSpan.FromMilliseconds(
                Math.Ceiling((due - timestamp) * 1000d / _time.TimestampFrequency)
            );

    private long Add(long timestamp, TimeSpan duration)
    {
        var delta = (long)Math.Ceiling(duration.TotalSeconds * _time.TimestampFrequency);
        return checked(timestamp + delta);
    }
}
