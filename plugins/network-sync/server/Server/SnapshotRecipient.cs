using Microsoft.Extensions.Logging;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server;

internal readonly record struct InputSample(ulong TargetTick, ulong T1Us, long ReceivedAt, InputFeedback Result);

internal sealed class SnapshotRecipient<TState>(
    string actorId, IZLinkBoundSession initialSession, ILogger logger, RewindValidator rewind, ulong snapshotUs,
    ISnapshotDelta<TState>? delta, long retainTicks)
{
    internal const int MaximumRetainedTicks = 128;
    // Channel 0 carries held input client-to-server. Channel 1 replaces snapshots for this recipient.
    private const byte SnapshotChannel = 1;
    private const int MaxUnreliableBodyBytes = 890;

    private IZLinkBoundSession _session = initialSession;
    private Admission? _admission;
    private PendingSnapshot? _pending;
    // Snapshots already sent, kept for the delta baseline (12 spec section 2).
    private readonly List<(long Tick, TState State)> _sent = [];
    private readonly long _retainTicks = Math.Min(retainTicks, MaximumRetainedTicks);
    private long _sentEpoch = long.MinValue;
    private long? _ackedTick;
    private ulong? _lastAckInputTick;
    private bool _needsReliableFull = true;

    public ulong? LastAppliedInputTick { get; private set; }
    public bool UsedFallbackInput { get; private set; }
    public InputSample? Feedback { get; set; }
    public RewindValidator Rewind { get; } = rewind;

    public void RecordAppliedInput(long? tick, bool usedFallback)
    {
        LastAppliedInputTick = (ulong?)tick;
        UsedFallbackInput = usedFallback;
    }

    public void ResetEpoch(long epoch)
    {
        Rewind.ResetEpoch(epoch);
        RecordAppliedInput(null, false);
        Feedback = null;
        ClearBaseline();
    }

    /// <summary>
    /// The Actor reconnected (a new session, or a disconnect notice): the new client holds no snapshot, so the
    /// old baseline is dropped and the next snapshot is full (12 spec section 3, section 8).
    /// </summary>
    public void Rebind(IZLinkBoundSession session)
    {
        _session = session;
        ClearBaseline();
    }

    public void ClearBaseline()
    {
        _pending = null;
        _sent.Clear();
        _ackedTick = null;
        _lastAckInputTick = null;
        _needsReliableFull = true;
    }

    /// <summary>
    /// Records the client's <c>last_snapshot_tick</c> as the delta baseline (12 spec section 2). A baseline the
    /// server no longer holds, another epoch, or no snapshot at all means the next snapshot is full.
    /// </summary>
    public void Acknowledge(long epoch, ulong inputTick, ulong? lastSnapshotTick)
    {
        if (epoch != _sentEpoch || (_lastAckInputTick is { } previous && inputTick <= previous))
            return;

        _lastAckInputTick = inputTick;
        if (lastSnapshotTick is not { } tick)
        {
            if (_ackedTick is not null)
            {
                _ackedTick = null;
                _needsReliableFull = true;
            }
        }
        else if (tick <= long.MaxValue && (_ackedTick is null || tick > (ulong)_ackedTick)
            && Find((long)tick) is not null)
        {
            _ackedTick = (long)tick;
        }
    }

    public void Replace(TickContext tick, TState state, ulong? lastActionId) =>
        _pending = new(tick, state, lastActionId, LastAppliedInputTick, UsedFallbackInput);

    public void Flush(string matchId, ulong tickUs, TimeProvider clock)
    {
        if (!IsAvailable() || _pending is not { } snapshot)
            return;

        var now = clock.GetTimestamp();
        var tick = snapshot.Tick;
        var feedback = Feedback is { } sample ? ToWireFeedback(sample, now, clock) : (FeedbackV1?)null;
        var anchor = Anchor(matchId, tick, tickUs, snapshotUs, now, clock);

        if (_sentEpoch != tick.Epoch)
        {
            ClearBaseline();
            _sentEpoch = tick.Epoch;
        }

        // Diff is a game callback and may throw before the snapshot is recorded.
        var reliableFull = _needsReliableFull;
        ValueTask? submission = null;
        if (!reliableFull && delta is not null && _ackedTick is { } baseTick && Find(baseTick) is { } baseline)
            submission = delta.TrySend(_session, baseline.State, snapshot.State, (ulong)baseTick, anchor,
                snapshot.LastActionId, snapshot.LastAppliedInputTick, snapshot.UsedFallbackInput, feedback);
        submission ??= SubmitSnapshot(_session,
            new NetworkSyncSnapshotV1<TState>(anchor, snapshot.State, snapshot.LastActionId,
                snapshot.LastAppliedInputTick, snapshot.UsedFallbackInput, feedback), reliableFull);

        _needsReliableFull = false;

        _pending = null;
        Rewind.RecordSent(tick.Epoch, tick.Tick, now);
        Feedback = null;
        if (delta is not null)
            Retain(tick.Tick, snapshot.State);
        _admission = new(submission.Value.AsTask(), reliableFull);
    }

    private (long Tick, TState State)? Find(long tick)
    {
        foreach (var entry in _sent)
            if (entry.Tick == tick)
                return entry;
        return null;
    }

    private void Retain(long tick, TState state)
    {
        _sent.RemoveAll(entry => entry.Tick <= tick - _retainTicks);
        if (_ackedTick is { } acked && acked <= tick - _retainTicks)
        {
            _ackedTick = null;
            _needsReliableFull = true;
        }
        _sent.Add((tick, state));
    }

    public void ReplyToPing(NetworkSyncPingV1 ping, TickContext tick, ulong tickUs,
        long receivedAt, TimeProvider clock)
    {
        if (_pending.HasValue || !IsAvailable())
            return;

        var now = clock.GetTimestamp();
        var call = _session.Send(new NetworkSyncPongV1(
            Anchor(ping.MatchId, tick, tickUs, snapshotUs, now, clock), ping.ProbeId, ping.T1Us,
            ElapsedUs(clock, receivedAt, now)));
        _admission = new(call.Async().AsTask(), ReliableFull: false);
    }

    public void Retire() => _ = ObserveAsync(_admission?.Task, logger, actorId);

    private bool IsAvailable()
    {
        if (_admission is { } admission)
        {
            if (!admission.Task.IsCompleted)
                return false;
            if (admission.ReliableFull && !admission.Task.IsCompletedSuccessfully)
                _needsReliableFull = true;
        }

        _ = ObserveAsync(_admission?.Task, logger, actorId);
        _admission = null;
        return true;
    }

    internal static async ValueTask SubmitSnapshot<TSnapshot>(
        IZLinkBoundSession session, TSnapshot snapshot, bool reliable = false)
    {
        if (!reliable)
        {
            try
            {
                await session.Send(snapshot).Unreliable(SnapshotChannel).Async().ConfigureAwait(false);
                return;
            }
            catch (ArgumentOutOfRangeException error) when (
                error.ParamName == "body" && error.ActualValue is int bytes && bytes > MaxUnreliableBodyBytes)
            {
                // The STREAM binding measures the encoded header and payload before admitting the message.
                NetworkSyncMetrics.RecordOversizeSnapshot();
            }
        }

        await session.Send(snapshot).Async().ConfigureAwait(false);
    }

    private readonly record struct Admission(Task Task, bool ReliableFull);

    private static async Task ObserveAsync(Task? admission, ILogger logger, string actorId)
    {
        if (admission is null)
            return;

        try
        {
            await admission.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            logger.LogWarning(error, "Network sync send admission failed for Actor {ActorId}.", actorId);
        }
    }

    private readonly record struct PendingSnapshot(
        TickContext Tick, TState State, ulong? LastActionId, ulong? LastAppliedInputTick, bool UsedFallbackInput);

    private static AnchorV1 Anchor(string matchId, TickContext tick, ulong tickUs, ulong snapshotUs, long now,
        TimeProvider clock) =>
        new(matchId, (ulong)tick.Epoch, (ulong)tick.Tick, tickUs, ElapsedUs(clock, tick.LogicalStartTimestamp, now),
            snapshotUs);

    private static ulong ElapsedUs(TimeProvider clock, long start, long end) =>
        (ulong)(clock.GetElapsedTime(start, end).Ticks / TimeSpan.TicksPerMicrosecond);

    private static FeedbackV1 ToWireFeedback(InputSample sample, long now, TimeProvider clock)
    {
        var marginTicks = sample.Result.ArrivalMargin?.Ticks ?? 0;
        var marginUs = Math.DivRem(marginTicks, TimeSpan.TicksPerMicrosecond, out var remainder)
            + Math.Sign(remainder);
        return new(sample.TargetTick, sample.T1Us, ElapsedUs(clock, sample.ReceivedAt, now), marginUs,
            sample.Result.Disposition.ToWire());
    }
}
