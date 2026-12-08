using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server;

/// <summary>Validates client view-time claims against snapshots admitted for one recipient.</summary>
internal sealed class RewindValidator(string matchId, long timestampFrequency, int tickRate,
    TimeSpan maxInterpolationDelay)
{
    internal static readonly TimeSpan MaximumRewind = TimeSpan.FromMilliseconds(200);
    // RTT sampling and the maximum rewind bound are separate decisions with the same current duration.
    internal static readonly TimeSpan RttSampleWindow = TimeSpan.FromMilliseconds(200);
    internal static int HistoryCapacity(int tickRate, TimeSpan maxInterpolationDelay)
    {
        var ticks = (Int128)(MaximumRewind + maxInterpolationDelay).Ticks * tickRate;
        return checked((int)((ticks + TimeSpan.TicksPerSecond - 1) / TimeSpan.TicksPerSecond + 1));
    }
    private readonly Queue<(long Tick, long SentAt)> _sent = new(256);
    private readonly Dictionary<long, long> _sentTicks = new(256);
    private readonly Queue<(long Rtt, long ReceivedAt)> _samples = new(64);
    private long _epoch = long.MinValue;
    private long _lastSampleTick = long.MinValue;
    private long _youngestSentTick = -1;

    public int SampleCount => _samples.Count;
    public long? OldestSampleExpiresAt => _samples.TryPeek(out var sample)
        ? unchecked(sample.ReceivedAt + ToTimestampUnits(RttSampleWindow))
        : null;

    public void ResetEpoch(long epoch)
    {
        _epoch = epoch;
        _sent.Clear();
        _sentTicks.Clear();
        _samples.Clear();
        _lastSampleTick = long.MinValue;
        _youngestSentTick = -1;
    }

    public void RecordSent(long epoch, long tick, long sentAt)
    {
        EnsureEpoch(epoch);
        var retention = ToTimestampUnits(MaximumRewind + maxInterpolationDelay);
        PruneSent(sentAt, retention);
        _sent.Enqueue((tick, sentAt));
        _sentTicks[tick] = sentAt;
        _youngestSentTick = tick;
    }

    /// <summary>
    /// The one rule that decides whether an input packet counts: it names this match and the current epoch.
    /// Delta baseline acknowledgement and RTT sampling both use it.
    /// </summary>
    public bool Admits(long currentEpoch, string inputMatchId, long inputEpoch) =>
        string.Equals(matchId, inputMatchId, StringComparison.Ordinal) && currentEpoch == inputEpoch;

    public bool Observe(long epoch, string observedMatchId, long observedEpoch, long snapshotTick, long arrivedAt)
    {
        EnsureEpoch(epoch);
        if (!Admits(epoch, observedMatchId, observedEpoch)
            || snapshotTick <= _lastSampleTick
            || !_sentTicks.ContainsKey(snapshotTick))
            return false;

        _lastSampleTick = snapshotTick;
        var rtt = Math.Max(0, unchecked(arrivedAt - _sentTicks[snapshotTick]));
        _samples.Enqueue((rtt, arrivedAt));
        return true;
    }

    public bool ObserveInput<TInput, TAction>(NetworkSyncInputV1<TInput, TAction> input,
        long currentEpoch, long arrivedAt) =>
        input.LastSnapshotTick is { } tick
        && Observe(currentEpoch, input.MatchId, unchecked((long)input.Epoch), unchecked((long)tick), arrivedAt);

    public NetworkSyncActionValidation Validate(long epoch, long arrivalTick, long claimedTick, long nextTick,
        double fraction, long now, NetworkSyncRewindFailurePolicy policy)
    {
        EnsureEpoch(epoch);
        PruneSent(now, ToTimestampUnits(MaximumRewind + maxInterpolationDelay));
        var sampleLifetime = ToTimestampUnits(RttSampleWindow);
        while (_samples.TryPeek(out var oldSample)
               && unchecked(now - oldSample.ReceivedAt) > sampleLifetime)
        {
            _samples.Dequeue();
        }

        var oldestSent = _sent.TryPeek(out var oldest) ? oldest.Tick : -1;
        var youngestSent = _youngestSentTick;

        var sentClaim = claimedTick < nextTick
            && _sentTicks.ContainsKey(claimedTick) && _sentTicks.ContainsKey(nextTick);
        var sampleRtt = long.MaxValue;
        foreach (var sample in _samples)
            sampleRtt = Math.Min(sampleRtt, sample.Rtt);
        var earliestTime = arrivalTick - (double)sampleRtt * tickRate / timestampFrequency
            - maxInterpolationDelay.TotalSeconds * tickRate;
        var earliest = Math.Max(arrivalTick - MaximumRewind.TotalSeconds * tickRate, earliestTime);
        var claim = ClaimMoment(claimedTick, nextTick, fraction);
        var valid = sampleRtt != long.MaxValue && sentClaim
            && claimedTick < arrivalTick && nextTick < arrivalTick
            && fraction is >= 0 and < 1 && claim >= earliest;
        if (valid)
            return new(NetworkSyncActionValidationStatus.Accepted, claimedTick, nextTick, fraction);

        return policy switch
        {
            NetworkSyncRewindFailurePolicy.Reject => new(NetworkSyncActionValidationStatus.Rejected, arrivalTick, arrivalTick, 0),
            NetworkSyncRewindFailurePolicy.Current => new(NetworkSyncActionValidationStatus.Current, arrivalTick, arrivalTick, 0),
            NetworkSyncRewindFailurePolicy.Clamp when sampleRtt != long.MaxValue && youngestSent >= 0 =>
                Clamp(claim, Math.Max(oldestSent, (long)Math.Ceiling(earliest)), Math.Min(arrivalTick - 1, youngestSent), arrivalTick),
            NetworkSyncRewindFailurePolicy.Clamp => new(NetworkSyncActionValidationStatus.Clamped, arrivalTick, arrivalTick, 0),
            _ => throw new ArgumentOutOfRangeException(nameof(policy))
        };
    }

    private void EnsureEpoch(long epoch)
    {
        if (_epoch != epoch)
            ResetEpoch(epoch);
    }

    private void PruneSent(long now, long retention)
    {
        while (_sent.TryPeek(out var oldest) && unchecked(now - oldest.SentAt) > retention)
        {
            _sent.Dequeue();
            _sentTicks.Remove(oldest.Tick);
        }
        if (_sent.Count == 0)
            _youngestSentTick = -1;
    }

    private static double ClaimMoment(long fromTick, long toTick, double fraction) =>
        fromTick + ((double)toTick - fromTick) * Math.Clamp(fraction, 0, 1);

    private long ToTimestampUnits(TimeSpan duration) =>
        checked((long)((Int128)duration.Ticks * timestampFrequency / TimeSpan.TicksPerSecond));

    private static NetworkSyncActionValidation Clamp(double claim, long lower, long upper, long arrivalTick)
    {
        // An empty interval has no end inside the 200 ms rewind bound (§9), so judge at the arrival tick.
        if (upper < lower)
            return new(NetworkSyncActionValidationStatus.Current, arrivalTick, arrivalTick, 0);
        var tick = Math.Clamp(claim, lower, upper);
        var before = (long)Math.Floor(tick);
        var after = (long)Math.Ceiling(tick);
        return new(NetworkSyncActionValidationStatus.Clamped, before, after, tick - before);
    }
}
