using Microsoft.Extensions.Logging;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server;

internal readonly record struct InputSample(ulong TargetTick, ulong T1Us, long ReceivedAt, InputFeedback Result);

internal sealed class SnapshotRecipient<TState>(
    string actorId, IZLinkBoundSession initialSession, ILogger logger, RewindValidator rewind, ulong snapshotUs,
    NetworkSyncPayloadCodec? codec, ISnapshotDelta<TState>? delta, long retainTicks)
{
    internal const int MaximumRetainedTicks = 128;

    private IZLinkBoundSession _session = initialSession;
    private Task? _admission;
    private PendingSnapshot? _pending;
    // Snapshots already sent, kept for the delta baseline (12 spec section 2).
    private readonly List<(long Tick, TState State)> _sent = [];
    private readonly long _retainTicks = Math.Min(retainTicks, MaximumRetainedTicks);
    private long _sentEpoch = long.MinValue;
    private long? _ackedTick;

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
        _sent.Clear();
        _ackedTick = null;
    }

    /// <summary>
    /// Records the client's <c>last_snapshot_tick</c> as the delta baseline (12 spec section 2). A baseline the
    /// server no longer holds, another epoch, or no snapshot at all means the next snapshot is full.
    /// </summary>
    public void Acknowledge(long epoch, ulong? lastSnapshotTick)
    {
        if (epoch != _sentEpoch)
            return;
        if (lastSnapshotTick is not { } tick)
        {
            _ackedTick = null;
            return;
        }
        if (tick > long.MaxValue || (_ackedTick is { } acked && tick <= (ulong)acked))
            return;
        foreach (var (sentTick, _) in _sent)
        {
            if (sentTick == (long)tick)
            {
                _ackedTick = sentTick;
                return;
            }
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

        // Diff may throw (a game callback). Nothing below changes state until the send call exists, so the
        // caller's close-and-rethrow path (04 spec section 1) loses no snapshot bookkeeping.
        IZLinkBoundSessionSendCall? call = null;
        if (delta is not null && _ackedTick is { } baseTick && Find(baseTick) is { } baseline)
            call = delta.TrySend(_session, baseline.State, snapshot.State, (ulong)baseTick, anchor, snapshot.LastActionId,
                snapshot.LastAppliedInputTick, snapshot.UsedFallbackInput, feedback);
        call ??= codec is null
            ? _session.Send(new NetworkSyncSnapshotV1<TState>(anchor, snapshot.State, snapshot.LastActionId,
                snapshot.LastAppliedInputTick, snapshot.UsedFallbackInput, feedback))
            : _session.Send(new NetworkSyncSnapshotV1<byte[]>(anchor, codec.Encode(snapshot.State), snapshot.LastActionId,
                snapshot.LastAppliedInputTick, snapshot.UsedFallbackInput, feedback, codec.ContentType));

        _pending = null;
        Rewind.RecordSent(tick.Epoch, tick.Tick, now);
        Feedback = null;
        if (delta is not null)
            Retain(tick.Tick, snapshot.State);
        Begin(call);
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
            _ackedTick = null;
        _sent.Add((tick, state));
    }

    public void ReplyToPing(NetworkSyncPingV1 ping, TickContext tick, ulong tickUs,
        long receivedAt, TimeProvider clock)
    {
        if (_pending.HasValue || !IsAvailable())
            return;

        var now = clock.GetTimestamp();
        Begin(_session.Send(new NetworkSyncPongV1(
            Anchor(ping.MatchId, tick, tickUs, snapshotUs, now, clock), ping.ProbeId, ping.T1Us,
            ElapsedUs(clock, receivedAt, now))));
    }

    public void Retire() => _ = ObserveAsync(_admission, logger, actorId);

    private bool IsAvailable()
    {
        if (_admission is { IsCompleted: false })
            return false;

        _ = ObserveAsync(_admission, logger, actorId);
        _admission = null;
        return true;
    }

    private void Begin(IZLinkBoundSessionSendCall call) => _admission = call.Async().AsTask();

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
